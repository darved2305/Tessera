package worker

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
	"github.com/darved2305/Tessera/internal/config"
	"github.com/darved2305/Tessera/internal/engine"
	"github.com/darved2305/Tessera/internal/hardware"
	"github.com/darved2305/Tessera/internal/memory"
)

const (
	maxDetailBytes = 256
	quietInterval  = 10 * time.Millisecond
)

func superviseRuntime(ctx context.Context, lending *lender, cfg config.Engine, model *tesserav1.Model, board *statusBoard, work *executor, storage memory.Config, calibration Calibration, stablePeriod time.Duration, retry Backoff, logger *slog.Logger) error {
	if err := memory.Prepare(storage.Directory); err != nil {
		return err
	}
	cfg.SlotDirectory = storage.Directory
	failures := 0
	for {
		lent, giveBack, allowed := lending.await(ctx)
		if !allowed {
			return nil
		}
		started := time.Now()
		e, err := engine.Start(lent, cfg, logger)
		if lent.Err() != nil {
			if err == nil {
				e.Stop()
			}
			giveBack()
			continue
		}
		if err != nil && failures == 0 {
			giveBack()
			return err
		}
		if err == nil {
			logger.Info("engine ready", "pid", e.PID(), "load", e.LoadDuration().Round(time.Millisecond))
			lending.setEngine(e.PID())
			err = monitorEngine(lent, lending.config, e, cfg, model, board, work, storage, calibration, logger)
			e.Stop()
		}
		stopped := lent.Err() != nil
		giveBack()
		if stopped {
			continue
		}
		if time.Since(started) > stablePeriod {
			failures = 0
		}
		failures++
		delay := retry.delay(failures)
		logger.Error("engine failed", "error", err, "retry_in", delay.Round(time.Millisecond))
		board.update(func(status *tesserav1.WorkerStatus) {
			status.Health = tesserav1.RuntimeHealth_RUNTIME_HEALTH_FAILED
			status.HealthDetail = shortDetail(err)
			status.BusySlots = nil
			status.TotalSlots, status.RestSlots = 0, 0
			status.Models = nil
			status.Speeds = nil
			status.Apis = nil
		})
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(delay):
		}
	}
}

func monitorEngine(ctx context.Context, lending Lending, e *engine.Engine, cfg config.Engine, model *tesserav1.Model, board *statusBoard, work *executor, storage memory.Config, calibration Calibration, logger *slog.Logger) error {
	properties := e.Properties()
	loaded := proto.CloneOf(model)
	loaded.Quantization = properties.Quantization
	loaded.ContextPerSlot = uint32(properties.ContextPerSlot)
	storage.Identity = fmt.Sprintf("%s %s %d", loaded.Sha256, properties.Build, properties.ContextPerSlot)
	measured, err := calibration.run(ctx, e.Client(), storage.Identity+" on "+cfg.GPULayers+" layers", cfg.Slots)
	if err != nil {
		if returning(ctx) {
			e.Kill()
		}
		return err
	}
	loaded.TokensPerByte = measured.TokensPerByte
	promptPerSecond := 0.0
	if len(measured.Speeds) > 0 {
		promptPerSecond = measured.Speeds[0].PromptTokensPerSecond
	}
	remembered, err := memory.Open(e.Client(), properties.Slots, promptPerSecond, storage, logger)
	if err != nil {
		return err
	}
	defer func() {
		work.withdraw()
		savingTime := storage.TransferTimeout
		if returning(ctx) {
			savingTime = min(savingTime, lending.FinishTimeout)
			board.update(func(status *tesserav1.WorkerStatus) {
				status.Health = tesserav1.RuntimeHealth_RUNTIME_HEALTH_STARTING
				status.BusySlots = nil
			})
		}
		if returning(ctx) && !becomesQuiet(ctx, e.Client(), lending.QuietTimeout) {
			logger.Info("stopped the engine at once because it was still busy")
			e.Kill()
		}
		if e.Err() == nil {
			saving, cancel := context.WithTimeout(context.WithoutCancel(ctx), savingTime)
			defer cancel()
			if returning(ctx) {
				remembered.SaveContinued(saving)
			} else {
				remembered.SaveAll(saving)
			}
			measured.Speeds = board.snapshot().GetSpeeds()
			if err := calibration.save(measured); err != nil {
				logger.Warn("save measured speed", "error", err)
			}
		}
	}()
	apis, err := answeredAPIs(ctx, e.Client())
	if err != nil {
		return err
	}
	work.trust(measured.Speeds, calibration.LearningWindow)
	work.use(remembered, loaded.Sha256, properties.Slots)
	board.update(func(status *tesserav1.WorkerStatus) {
		status.Health = tesserav1.RuntimeHealth_RUNTIME_HEALTH_READY
		status.HealthDetail = ""
		status.TotalSlots = uint32(properties.Slots)
		status.RestSlots = uint32(cfg.RestSlots)
		status.Models = []*tesserav1.Model{loaded}
		status.Speeds = measured.Speeds
		status.Apis = apis
	})
	ticker := time.NewTicker(config.Milliseconds(cfg.ProbeIntervalMS))
	defer ticker.Stop()
	failed := 0
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-e.Done():
			return e.Err()
		case <-ticker.C:
		}
		ready, err := e.Client().Ready(ctx)
		if err != nil || !ready {
			if failed++; failed == cfg.MaxFailedProbes {
				return fmt.Errorf("engine failed %d health checks in a row", failed)
			}
			continue
		}
		failed = 0
		remembered.Expire(time.Now())
		busy, busyErr := e.Client().BusySlots(ctx)
		board.update(func(status *tesserav1.WorkerStatus) {
			status.BusySlots = nil
			if busyErr == nil {
				reported := uint32(busy)
				status.BusySlots = &reported
			}
		})
	}
}

func answeredAPIs(ctx context.Context, client *engine.Client) ([]tesserav1.API, error) {
	apis := []tesserav1.API{tesserav1.API_API_UNSPECIFIED}
	for _, api := range []tesserav1.API{tesserav1.API_API_CHAT, tesserav1.API_API_MESSAGES, tesserav1.API_API_COUNT_TOKENS, tesserav1.API_API_RESPONSES} {
		answers, err := client.Answers(ctx, enginePaths[api])
		if err != nil {
			return nil, err
		}
		if answers {
			apis = append(apis, api)
		}
	}
	return apis, nil
}

func becomesQuiet(ctx context.Context, client *engine.Client, timeout time.Duration) bool {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()
	for {
		if busy, err := client.BusySlots(ctx); err == nil && busy == 0 {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(quietInterval):
		}
	}
}

func refreshMemory(board *statusBoard) {
	available, err := hardware.ReadMemoryStatus()
	board.update(func(status *tesserav1.WorkerStatus) {
		status.AvailableMemoryBytes = nil
		status.MemoryPressure = ""
		if err == nil {
			status.AvailableMemoryBytes = available.AvailableBytes
			status.MemoryPressure = available.Pressure
		}
	})
}

func shortDetail(err error) string {
	line, _, _ := strings.Cut(err.Error(), "\n")
	return strings.ToValidUTF8(line[:min(len(line), maxDetailBytes)], "")
}
