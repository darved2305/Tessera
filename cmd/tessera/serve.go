package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/darved2305/Tessera/internal/config"
	"github.com/darved2305/Tessera/internal/coordinator"
)

const (
	inactiveWorkerRetention = 10 * time.Minute
	maxWorkers              = 256
)

func serveCluster(ctx context.Context, args []string, _, stderr io.Writer) error {
	cfg := config.Default()
	flags := newFlags("serve", &cfg, stderr)
	flags.StringVar(&cfg.Serve.Listen, "listen", cfg.Serve.Listen, "`address` for workers and status requests")
	flags.BoolVar(&cfg.Serve.AllowInsecureNetwork, "allow-insecure-network", cfg.Serve.AllowInsecureNetwork,
		"listen beyond this machine without encryption or authentication")
	flags.IntVar(&cfg.Serve.HeartbeatIntervalMS, "heartbeat-interval-ms", cfg.Serve.HeartbeatIntervalMS, "time between worker heartbeats")
	flags.IntVar(&cfg.Serve.LeaseTimeoutMS, "lease-timeout-ms", cfg.Serve.LeaseTimeoutMS, "silence after which a worker session expires")
	if err := parseFlags(flags, &cfg, args); err != nil {
		return err
	}
	logger, err := cfg.Logger(stderr)
	if err != nil {
		return err
	}
	c, err := coordinator.New(coordinator.Config{
		HeartbeatInterval: time.Duration(cfg.Serve.HeartbeatIntervalMS) * time.Millisecond,
		LeaseTimeout:      time.Duration(cfg.Serve.LeaseTimeoutMS) * time.Millisecond,
		Retention:         inactiveWorkerRetention,
		MaxWorkers:        maxWorkers,
	}, logger)
	if err != nil {
		return err
	}
	listener, err := listen(cfg.Serve)
	if err != nil {
		return err
	}
	logger.Info("coordinator listening", "address", listener.Addr().String())
	if err := c.Serve(ctx, listener); err != nil {
		return err
	}
	logger.Info("coordinator stopped")
	return nil
}

func listen(cfg config.Serve) (net.Listener, error) {
	address, err := net.ResolveTCPAddr("tcp", cfg.Listen)
	if err != nil {
		return nil, fmt.Errorf("resolve listen address: %w", err)
	}
	if !address.IP.IsLoopback() && !cfg.AllowInsecureNetwork {
		return nil, fmt.Errorf("%s is reachable from other machines and connections are not encrypted or authenticated, "+
			"pass --allow-insecure-network to accept this on a trusted network", cfg.Listen)
	}
	listener, err := net.ListenTCP("tcp", address)
	if err != nil {
		return nil, fmt.Errorf("listen for workers: %w", err)
	}
	return listener, nil
}
