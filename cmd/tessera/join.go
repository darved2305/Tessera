package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"time"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
	"github.com/darved2305/Tessera/internal/access"
	"github.com/darved2305/Tessera/internal/config"
	"github.com/darved2305/Tessera/internal/memory"
	"github.com/darved2305/Tessera/internal/owner"
	"github.com/darved2305/Tessera/internal/worker"
)

func joinCluster(ctx context.Context, args []string, _, stderr io.Writer) error {
	cfg := config.Default()
	flags := newFlags("join", &cfg, stderr)
	addEngineFlags(flags, &cfg.Engine)
	flags.StringVar(&cfg.Join.Coordinator, "coordinator", cfg.Join.Coordinator, "coordinator `address`")
	flags.StringVar(&cfg.Join.TokenFile, "token-file", cfg.Join.TokenFile, "worker token `file` from the coordinator")
	flags.StringVar(&cfg.Join.WorkerID, "id", cfg.Join.WorkerID, "worker `identity`, generated and saved when empty")
	flags.StringVar(&cfg.Join.StateDirectory, "state-dir", cfg.Join.StateDirectory, "`directory` for the saved identity")
	flags.IntVar(&cfg.Engine.RestSlots, "rest-slots", cfg.Engine.RestSlots, "extra slots kept for conversations, batch work runs on at most --slots at once")
	flags.BoolVar(&cfg.Memory.Enabled, "save-conversations", cfg.Memory.Enabled, "keep recent conversations on disk so they resume quickly")
	flags.IntVar(&cfg.Memory.LimitMB, "save-limit-mb", cfg.Memory.LimitMB, "most disk space used by saved conversations")
	flags.StringVar(&cfg.Join.Until, "until", cfg.Join.Until, "give the machine back at this `time`: 18:00, 90m or an RFC 3339 time")
	flags.Func("when-idle", "lend only after this `time` without keyboard, mouse or heavy use, such as 5m (macOS)", func(value string) error {
		idle, err := time.ParseDuration(value)
		if err != nil || idle < time.Second {
			return errors.New("must be a length of at least 1s, such as 5m")
		}
		cfg.Join.Lending.IdleAfterMS = int(idle.Milliseconds())
		return nil
	})
	simulated := flags.Bool("simulate", false, "join without an inference engine, for testing")
	flags.IntVar(&cfg.Join.SimulatedPromptRate, "simulated-prompt-rate", cfg.Join.SimulatedPromptRate, "prompt `tokens` per second with --simulate")
	flags.IntVar(&cfg.Join.SimulatedOutputRate, "simulated-output-rate", cfg.Join.SimulatedOutputRate, "output `tokens` per second with --simulate")
	if err := parseFlags(flags, &cfg, args); err != nil {
		return err
	}
	if err := cfg.Join.Validate(); err != nil {
		return err
	}
	logger, err := cfg.Logger(stderr)
	if err != nil {
		return err
	}
	var until time.Time
	if cfg.Join.Until != "" {
		if until, err = worker.ParseUntil(cfg.Join.Until, time.Now()); err != nil {
			return err
		}
	}
	token, err := findToken(cfg.Join.TokenFile, access.WorkerTokenFile)
	if err != nil {
		return err
	}
	directory, err := stateDirectory(cfg.Join.StateDirectory)
	if err != nil {
		return err
	}
	if named := token.Worker(); named != "" && cfg.Join.WorkerID != "" && cfg.Join.WorkerID != named {
		return fmt.Errorf("the token belongs to worker %s, not %s", named, cfg.Join.WorkerID)
	} else if named != "" {
		cfg.Join.WorkerID = named
	}
	if cfg.Join.WorkerID == "" {
		if cfg.Join.WorkerID, err = worker.LoadOrCreateID(directory); err != nil {
			return err
		}
	}
	if !tesserav1.ValidIdentifier(cfg.Join.WorkerID) {
		return fmt.Errorf("worker identity %q must be 1 to 64 letters, digits, dots, dashes or underscores", cfg.Join.WorkerID)
	}
	storage := memory.Config{
		LimitBytes:      int64(cfg.Memory.LimitMB) << 20,
		MinFreeBytes:    int64(cfg.Memory.MinFreeMB) << 20,
		HourlyBytes:     int64(cfg.Memory.HourlyWriteMB) << 20,
		MaxAge:          time.Duration(cfg.Memory.MaxAgeMinutes) * time.Minute,
		MinSaving:       config.Milliseconds(cfg.Memory.MinSavingMS),
		TransferTimeout: config.Milliseconds(cfg.Memory.TransferTimeoutMS),
	}
	if cfg.Memory.Enabled {
		storage.Directory = filepath.Join(directory, "conversations", cfg.Join.WorkerID)
	}
	err = worker.Run(ctx, worker.Config{
		Coordinator: cfg.Join.Coordinator,
		ID:          cfg.Join.WorkerID,
		Simulated:   *simulated,
		Memory:      storage,
		Calibration: worker.Calibration{
			Directory:       filepath.Join(directory, "workers", cfg.Join.WorkerID),
			MaxPromptWords:  cfg.Join.CalibrationWords,
			MaxOutputTokens: cfg.Join.CalibrationTokens,
			Target:          config.Milliseconds(cfg.Join.CalibrationTargetMS),
			Timeout:         config.Milliseconds(cfg.Join.CalibrationTimeoutMS),
			LearningWindow:  cfg.Join.LearningWindow,
		},
		Simulation: worker.Simulation{
			PromptTokensPerSecond:     float64(cfg.Join.SimulatedPromptRate),
			GenerationTokensPerSecond: float64(cfg.Join.SimulatedOutputRate),
		},
		Engine: cfg.Engine,
		Timing: worker.Timing{
			RegistrationTimeout: config.Milliseconds(cfg.Join.RegistrationTimeoutMS),
			DuplicateTimeout:    config.Milliseconds(cfg.Join.DuplicateTimeoutMS),
			StableEngine:        config.Milliseconds(cfg.Join.StableEngineMS),
			DrainTimeout:        config.Milliseconds(cfg.Join.DrainTimeoutMS),
			Retry: worker.Backoff{
				Base: config.Milliseconds(cfg.Join.RetryBaseMS),
				Max:  config.Milliseconds(cfg.Join.RetryMaxMS),
			},
		},
		DialOptions: token.DialOptions(),
		Until:       until,
		Lending: worker.Lending{
			Directory:     directory,
			Rules:         owner.Rules{IdleAfter: config.Milliseconds(cfg.Join.Lending.IdleAfterMS), BusyCPUPercent: float64(cfg.Join.Lending.BusyCPUPercent)},
			CheckInterval: config.Milliseconds(cfg.Join.Lending.CheckIntervalMS),
			InputInterval: config.Milliseconds(cfg.Join.Lending.InputIntervalMS),
			CPUWindow:     config.Milliseconds(cfg.Join.Lending.CPUWindowMS),
			FinishTimeout: config.Milliseconds(cfg.Join.Lending.FinishTimeoutMS),
			QuietTimeout:  config.Milliseconds(cfg.Join.Lending.QuietTimeoutMS),
		},
	}, logger.With("worker", cfg.Join.WorkerID))
	if ctx.Err() != nil && errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}
