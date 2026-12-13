package main

import (
	"context"
	"errors"
	"io"

	"github.com/darved2305/Tessera/internal/access"
	"github.com/darved2305/Tessera/internal/config"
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
	token, err := findToken(cfg.Join.TokenFile, access.WorkerTokenFile)
	if err != nil {
		return err
	}
	if cfg.Join.WorkerID == "" {
		directory, err := stateDirectory(cfg.Join.StateDirectory)
		if err != nil {
			return err
		}
		if cfg.Join.WorkerID, err = worker.LoadOrCreateID(directory); err != nil {
			return err
		}
	}
	err = worker.Run(ctx, worker.Config{
		Coordinator: cfg.Join.Coordinator,
		ID:          cfg.Join.WorkerID,
		Simulated:   *simulated,
		Simulation: worker.Simulation{
			PromptTokensPerSecond:     float64(cfg.Join.SimulatedPromptRate),
			GenerationTokensPerSecond: float64(cfg.Join.SimulatedOutputRate),
		},
		Engine: cfg.Engine,
		Timing: worker.Timing{
			RegistrationTimeout: config.Milliseconds(cfg.Join.RegistrationTimeoutMS),
			DuplicateTimeout:    config.Milliseconds(cfg.Join.DuplicateTimeoutMS),
			DrainTimeout:        config.Milliseconds(cfg.Join.DrainTimeoutMS),
			Retry: worker.Backoff{
				Base: config.Milliseconds(cfg.Join.RetryBaseMS),
				Max:  config.Milliseconds(cfg.Join.RetryMaxMS),
			},
		},
		DialOptions: token.DialOptions(),
	}, logger.With("worker", cfg.Join.WorkerID))
	if ctx.Err() != nil && errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}
