package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"path/filepath"

	"github.com/darved2305/Tessera/internal/access"
	"github.com/darved2305/Tessera/internal/config"
	"github.com/darved2305/Tessera/internal/coordinator"
)

func serveCluster(ctx context.Context, args []string, _, stderr io.Writer) error {
	cfg := config.Default()
	flags := newFlags("serve", &cfg, stderr)
	flags.StringVar(&cfg.Serve.Listen, "listen", cfg.Serve.Listen, "`address` for workers and status requests")
	flags.StringVar(&cfg.Serve.StateDirectory, "state-dir", cfg.Serve.StateDirectory, "`directory` for the coordinator key and tokens")
	flags.IntVar(&cfg.Serve.HeartbeatIntervalMS, "heartbeat-interval-ms", cfg.Serve.HeartbeatIntervalMS, "time between worker heartbeats")
	flags.IntVar(&cfg.Serve.LeaseTimeoutMS, "lease-timeout-ms", cfg.Serve.LeaseTimeoutMS, "silence after which a worker session expires")
	flags.IntVar(&cfg.Serve.MaxWorkers, "max-workers", cfg.Serve.MaxWorkers, "most workers remembered at once")
	if err := parseFlags(flags, &cfg, args); err != nil {
		return err
	}
	if err := cfg.Serve.Validate(); err != nil {
		return err
	}
	logger, err := cfg.Logger(stderr)
	if err != nil {
		return err
	}
	c, err := coordinator.New(coordinator.Config{
		HeartbeatInterval:   config.Milliseconds(cfg.Serve.HeartbeatIntervalMS),
		LeaseTimeout:        config.Milliseconds(cfg.Serve.LeaseTimeoutMS),
		Retention:           config.Milliseconds(cfg.Serve.RetentionMS),
		RegistrationTimeout: config.Milliseconds(cfg.Serve.RegistrationTimeoutMS),
		ShutdownTimeout:     config.Milliseconds(cfg.Serve.ShutdownTimeoutMS),
		MaxWorkers:          cfg.Serve.MaxWorkers,
	}, logger)
	if err != nil {
		return err
	}
	directory, err := coordinatorDirectory(cfg.Serve.StateDirectory)
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", cfg.Serve.Listen)
	if err != nil {
		return fmt.Errorf("listen for workers: %w", err)
	}
	defer listener.Close()
	credentials, err := access.LoadOrCreate(directory)
	if err != nil {
		return err
	}
	logger.Info("coordinator listening", "address", listener.Addr().String(),
		"worker_token_file", filepath.Join(directory, access.WorkerTokenFile),
		"admin_token_file", filepath.Join(directory, access.AdminTokenFile))
	if err := c.Serve(ctx, listener, credentials.ServerOptions()...); err != nil {
		return err
	}
	logger.Info("coordinator stopped")
	return nil
}
