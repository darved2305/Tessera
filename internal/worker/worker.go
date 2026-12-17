package worker

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
	"github.com/darved2305/Tessera/internal/config"
	"github.com/darved2305/Tessera/internal/engine"
	"github.com/darved2305/Tessera/internal/hardware"
	"github.com/darved2305/Tessera/internal/memory"
	"github.com/darved2305/Tessera/internal/owner"
)

type Timing struct {
	RegistrationTimeout time.Duration
	DuplicateTimeout    time.Duration
	DrainTimeout        time.Duration
	StableEngine        time.Duration
	Retry               Backoff
}

type Config struct {
	Coordinator string
	ID          string
	Simulated   bool
	Simulation  Simulation
	Calibration Calibration
	Memory      memory.Config
	Engine      config.Engine
	Timing      Timing
	DialOptions []grpc.DialOption
	Until       time.Time
	Lending     Lending
}

func Run(ctx context.Context, cfg Config, logger *slog.Logger) error {
	if cfg.ID == "" || cfg.Coordinator == "" {
		return errors.New("worker identity and coordinator address are required")
	}
	if err := cfg.Memory.Validate(); err != nil {
		return err
	}
	register, err := describe(ctx, cfg)
	if err != nil {
		return err
	}
	var end *endTime
	if !cfg.Until.IsZero() {
		if !time.Now().Before(cfg.Until) {
			return fmt.Errorf("the end time %s has already passed", cfg.Until.Format(time.RFC3339))
		}
		var stopAtEnd context.CancelCauseFunc
		ctx, stopAtEnd = context.WithCancelCause(ctx)
		defer stopAtEnd(nil)
		end = &endTime{at: cfg.Until.Round(0), stop: stopAtEnd}
		go end.watch(ctx)
		logger.Info("available until", "end", end.at.Format(time.RFC3339), "left", time.Until(end.at).Round(time.Second))
	}
	ctx, fail := context.WithCancelCause(ctx)
	defer fail(nil)
	reporter := owner.NewReporter(cfg.Lending.Directory, cfg.ID)
	defer reporter.Close()
	runtimeCtx, stopRuntime := context.WithCancelCause(context.WithoutCancel(ctx))
	var runtime sync.WaitGroup
	stop := func() {
		stopRuntime(context.Cause(ctx))
		runtime.Wait()
	}
	defer stop()

	board := newStatusBoard(&tesserav1.WorkerStatus{
		Health:             tesserav1.RuntimeHealth_RUNTIME_HEALTH_STARTING,
		SavesConversations: cfg.Memory.Directory != "" && !cfg.Simulated,
	})
	work := newExecutor(board, logger)
	var model *tesserav1.Model
	if !cfg.Simulated {
		if model, err = describeModel(ctx, cfg.Engine); err != nil {
			return err
		}
	}
	lending := newLender(cfg.Lending, reporter, model.GetSizeBytes(), work, board, logger)
	if err := lending.prepare(ctx); err != nil {
		return err
	}
	watchCtx, stopWatching := context.WithCancel(ctx)
	var watching sync.WaitGroup
	defer watching.Wait()
	defer stopWatching()
	watching.Go(func() { lending.run(watchCtx) })
	if cfg.Simulated {
		if cfg.Simulation.PromptTokensPerSecond <= 0 || cfg.Simulation.GenerationTokensPerSecond <= 0 || cfg.Engine.Slots < 1 {
			return errors.New("simulated speeds and slots must be positive")
		}
		model = simulatedModelInfo()
		model.ContextPerSlot = uint32(cfg.Engine.ContextPerSlot)
		measured, err := cfg.Calibration.run(ctx, cfg.Simulation, fmt.Sprintf("simulated %v", cfg.Simulation), cfg.Engine.Slots)
		if err != nil {
			return err
		}
		model.TokensPerByte = measured.TokensPerByte
		work.trust(measured.Speeds, cfg.Calibration.LearningWindow)
		work.use(cfg.Simulation, model.Sha256, cfg.Engine.EngineSlots())
		board.update(func(status *tesserav1.WorkerStatus) {
			status.Health = tesserav1.RuntimeHealth_RUNTIME_HEALTH_READY
			status.TotalSlots = uint32(cfg.Engine.EngineSlots())
			status.RestSlots = uint32(cfg.Engine.RestSlots)
			status.Models = []*tesserav1.Model{model}
			status.Speeds = measured.Speeds
		})
	} else {
		offered := proto.CloneOf(model)
		offered.ContextPerSlot = uint32(cfg.Engine.ContextPerSlot)
		board.update(func(status *tesserav1.WorkerStatus) { status.Models = []*tesserav1.Model{offered} })
		runtime.Go(func() {
			if err := superviseRuntime(runtimeCtx, lending, cfg.Engine, model, board, work, cfg.Memory, cfg.Calibration, cfg.Timing.StableEngine, cfg.Timing.Retry, logger); err != nil {
				fail(&runtimeError{err})
			}
		})
	}
	refreshMemory(board)

	l := &link{
		address:     cfg.Coordinator,
		dialOptions: cfg.DialOptions,
		register:    register,
		board:       board,
		work:        work,
		release:     releaseFor(ctx, work, cfg.Timing.DrainTimeout, stop, logger),
		end:         end,
		timing:      cfg.Timing,
		logger:      logger,
	}
	if err := l.maintain(ctx); err != nil {
		return err
	}
	if errors.Is(context.Cause(ctx), errEndTime) {
		stop()
		logger.Info("returned the machine to its owner", "after_end_time", time.Since(end.at).Round(time.Millisecond))
	}
	if failure, ok := errors.AsType[*runtimeError](context.Cause(ctx)); ok {
		return failure.err
	}
	return nil
}

func releaseFor(ctx context.Context, work *executor, drain time.Duration, stop func(), logger *slog.Logger) func() {
	return func() {
		wait := drain
		if errors.Is(context.Cause(ctx), errEndTime) {
			wait = 0
		}
		if !work.waitIdle(wait) {
			logger.Warn("stopping with unfinished requests", "attempts", len(work.activeAttempts()))
		}
		stop()
	}
}

type runtimeError struct {
	err error
}

func (e *runtimeError) Error() string { return e.err.Error() }

func describe(ctx context.Context, cfg Config) (*tesserav1.Register, error) {
	machine, err := hardware.Detect(ctx)
	if err != nil {
		return nil, err
	}
	hostname, err := os.Hostname()
	if err != nil {
		return nil, fmt.Errorf("read hostname: %w", err)
	}
	register := &tesserav1.Register{
		ProtocolVersion: tesserav1.ProtocolVersion,
		WorkerId:        cfg.ID,
		InstanceId:      rand.Text(),
		Simulated:       cfg.Simulated,
		Hardware: &tesserav1.Hardware{
			Hostname:      hostname,
			Os:            machine.OS,
			OsVersion:     machine.OSVersion,
			Architecture:  machine.Architecture,
			CpuModel:      machine.CPU.Model,
			LogicalCores:  uint32(machine.CPU.LogicalCores),
			MemoryBytes:   machine.Memory.TotalBytes,
			UnifiedMemory: machine.Memory.Unified,
		},
		Runtime: &tesserav1.Runtime{Engine: "simulated", Backend: "none"},
	}
	if cfg.Simulated {
		for _, gpu := range machine.GPUs {
			register.Hardware.Gpus = append(register.Hardware.Gpus, &tesserav1.Gpu{Name: gpu.Name})
		}
		return register, nil
	}
	if err := cfg.Engine.Validate(); err != nil {
		return nil, err
	}
	runtime, err := engine.Discover(ctx, cfg.Engine)
	if err != nil {
		return nil, err
	}
	backend := runtime.Backend
	if cfg.Engine.GPULayers == "0" {
		backend = "cpu"
	}
	register.Runtime = &tesserav1.Runtime{Engine: "llama.cpp", Version: runtime.Version, Backend: backend}
	for _, device := range runtime.Devices {
		if device.MemoryBytes > 0 {
			register.Hardware.Gpus = append(register.Hardware.Gpus, &tesserav1.Gpu{Name: device.Name, MemoryBytes: &device.MemoryBytes})
		}
	}
	return register, nil
}

func describeModel(ctx context.Context, cfg config.Engine) (*tesserav1.Model, error) {
	digest, err := engine.VerifyModel(ctx, cfg.Model, cfg.ModelSHA256)
	if err != nil {
		return nil, err
	}
	file, err := os.Stat(cfg.Model)
	if err != nil {
		return nil, fmt.Errorf("read model size: %w", err)
	}
	return &tesserav1.Model{Name: filepath.Base(cfg.Model), Sha256: digest, SizeBytes: uint64(file.Size())}, nil
}
