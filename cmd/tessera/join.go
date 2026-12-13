package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/darved2305/Tessera/internal/config"
	"github.com/darved2305/Tessera/internal/worker"
)

func joinCluster(ctx context.Context, args []string, _, stderr io.Writer) error {
	cfg := config.Default()
	flags := newFlags("join", &cfg, stderr)
	addEngineFlags(flags, &cfg.Engine)
	flags.StringVar(&cfg.Join.Coordinator, "coordinator", cfg.Join.Coordinator, "coordinator `address`")
	flags.StringVar(&cfg.Join.WorkerID, "id", cfg.Join.WorkerID, "worker `identity`, generated and saved when empty")
	simulated := flags.Bool("simulate", false, "join without an inference engine, for testing")
	if err := parseFlags(flags, &cfg, args); err != nil {
		return err
	}
	logger, err := cfg.Logger(stderr)
	if err != nil {
		return err
	}
	if cfg.Join.WorkerID == "" {
		directory, err := os.UserConfigDir()
		if err != nil {
			return fmt.Errorf("find configuration directory: %w", err)
		}
		if cfg.Join.WorkerID, err = worker.LoadOrCreateID(filepath.Join(directory, "tessera")); err != nil {
			return err
		}
	}
	return worker.Run(ctx, worker.Config{
		Coordinator: cfg.Join.Coordinator,
		ID:          cfg.Join.WorkerID,
		Simulated:   *simulated,
		Engine:      cfg.Engine,
		DialOptions: []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())},
	}, logger.With("worker", cfg.Join.WorkerID))
}
