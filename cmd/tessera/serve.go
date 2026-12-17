package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"time"

	"github.com/darved2305/Tessera/internal/access"
	"github.com/darved2305/Tessera/internal/api"
	"github.com/darved2305/Tessera/internal/config"
	"github.com/darved2305/Tessera/internal/coordinator"
	"github.com/darved2305/Tessera/internal/jobs"
	"github.com/darved2305/Tessera/internal/scheduler"
)

func serveCluster(ctx context.Context, args []string, _, stderr io.Writer) error {
	cfg := config.Default()
	flags := newFlags("serve", &cfg, stderr)
	flags.StringVar(&cfg.Serve.Listen, "listen", cfg.Serve.Listen, "`address` for workers and status requests")
	flags.StringVar(&cfg.Serve.API.Listen, "api-listen", cfg.Serve.API.Listen, "`address` for inference requests")
	flags.StringVar(&cfg.Serve.API.CertificateFile, "api-certificate", cfg.Serve.API.CertificateFile, "TLS certificate `file` for the API")
	flags.StringVar(&cfg.Serve.API.KeyFile, "api-certificate-key", cfg.Serve.API.KeyFile, "TLS private key `file` for the API")
	flags.StringVar(&cfg.Serve.StateDirectory, "state-dir", cfg.Serve.StateDirectory, "`directory` for the coordinator key and tokens")
	flags.BoolVar(&cfg.Serve.SharedWorkerToken, "allow-shared-worker-token", cfg.Serve.SharedWorkerToken, "also accept one token for every worker")
	flags.IntVar(&cfg.Serve.HeartbeatIntervalMS, "heartbeat-interval-ms", cfg.Serve.HeartbeatIntervalMS, "time between worker heartbeats")
	flags.IntVar(&cfg.Serve.LeaseTimeoutMS, "lease-timeout-ms", cfg.Serve.LeaseTimeoutMS, "silence after which a worker session expires")
	flags.StringVar(&cfg.Serve.Policy, "policy", cfg.Serve.Policy, "fastest_finish or least_busy")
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
	directory, err := coordinatorDirectory(cfg.Serve.StateDirectory)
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
		MaxQueue:            cfg.Serve.MaxQueue,
		MaxAttempts:         cfg.Serve.MaxAttempts,
		Policy:              scheduler.Policy(cfg.Serve.Policy),
		LearningWindow:      cfg.Serve.LearningWindow,
		QueueTimeout:        config.Milliseconds(cfg.Serve.QueueTimeoutMS),
		MaxHeadStart:        config.Milliseconds(cfg.Serve.MaxHeadStartMS),
		MaxHold:             config.Milliseconds(cfg.Serve.MaxHoldMS),
		KeptTurns:           cfg.Serve.KeptTurns,
		RereadTokens:        cfg.Serve.RereadTokens,
		OfferTimeout:        config.Milliseconds(cfg.Serve.OfferTimeoutMS),
		Approvals: func() (coordinator.Approvals, error) {
			names, enforced, err := access.ApprovedModels(directory)
			return coordinator.Approvals{Enforced: enforced, Names: names}, err
		},
	}, logger)
	if err != nil {
		return err
	}
	if names, enforced, err := access.ApprovedModels(directory); err == nil && enforced {
		logger.Info("only approved models are served", "approved", len(names))
	}
	saved, err := jobs.Open(directory, int64(cfg.Serve.Jobs.MaxStoredMB)<<20)
	if err != nil {
		return err
	}
	defer saved.Close()
	listener, err := net.Listen("tcp", cfg.Serve.Listen)
	if err != nil {
		return fmt.Errorf("listen for workers: %w", err)
	}
	defer listener.Close()
	credentials, err := access.LoadOrCreate(directory, cfg.Serve.SharedWorkerToken)
	if err != nil {
		return err
	}
	apiListener, err := listenAPI(cfg.Serve.API)
	if err != nil {
		return err
	}
	defer apiListener.Close()
	logger.Info("API listening", "api", apiListener.Addr().String(), "api_key_file", filepath.Join(directory, access.APIKeyFile))
	logger.Info("coordinator listening", "address", listener.Addr().String(),
		"admin_token_file", filepath.Join(directory, access.AdminTokenFile))
	handler := api.New(api.Config{
		RequestTimeout:  config.Milliseconds(cfg.Serve.API.RequestTimeoutMS),
		WriteTimeout:    config.Milliseconds(cfg.Serve.API.WriteTimeoutMS),
		MaxOutputTokens: cfg.Serve.API.MaxOutputTokens,
		MaxMessages:     cfg.Serve.API.MaxMessages,
		HeaderTimeout:   config.Milliseconds(cfg.Serve.API.HeaderTimeoutMS),
		IdleTimeout:     config.Milliseconds(cfg.Serve.API.IdleTimeoutMS),
		ResultBytes:     cfg.Serve.API.ResultMB << 20,
		ResultAge:       time.Duration(cfg.Serve.API.ResultMinutes) * time.Minute,
		BatchBytes:      int64(cfg.Serve.Jobs.MaxInputMB) << 20,
		BatchMaxAge:     time.Duration(cfg.Serve.Jobs.GiveUpHours) * time.Hour,
	}, c, credentials.AuthorizeAPI, logger)
	runner := jobs.NewRunner(saved, handler.Execute, c.Load, jobs.Config{
		MaxTries:  cfg.Serve.Jobs.MaxTries,
		RetryBase: config.Milliseconds(cfg.Serve.Jobs.RetryBaseMS),
		RetryMax:  config.Milliseconds(cfg.Serve.Jobs.RetryMaxMS),
		Interval:  config.Milliseconds(cfg.Serve.Jobs.CheckIntervalMS),
		KeepFor:   time.Duration(cfg.Serve.Jobs.KeepHours) * time.Hour,

		GroupMinShared: cfg.Serve.Jobs.GroupMinShared,
		GroupHold:      config.Milliseconds(cfg.Serve.Jobs.GroupHoldMS),
		GroupWarm:      config.Milliseconds(cfg.Serve.Jobs.GroupWarmMS),
	}, logger)
	handler.UseBatches(runner)
	batchesCtx, stopBatches := context.WithCancel(ctx)
	batchesStopped := make(chan struct{})
	go func() {
		defer close(batchesStopped)
		runner.Run(batchesCtx)
	}()
	defer func() {
		stopBatches()
		<-batchesStopped
	}()
	workersCtx, stopWorkers := context.WithCancel(context.WithoutCancel(ctx))
	defer stopWorkers()
	apiFinished := make(chan error, 1)
	go func() {
		defer stopWorkers()
		apiFinished <- handler.Serve(ctx, apiListener, config.Milliseconds(cfg.Serve.ShutdownTimeoutMS))
	}()
	err = c.Serve(workersCtx, listener, credentials.ServerOptions()...)
	apiListener.Close()
	if err := errors.Join(err, <-apiFinished); err != nil {
		return err
	}
	logger.Info("coordinator stopped")
	return nil
}

func listenAPI(cfg config.API) (net.Listener, error) {
	address, err := net.ResolveTCPAddr("tcp", cfg.Listen)
	if err != nil {
		return nil, fmt.Errorf("resolve API address: %w", err)
	}
	encrypted := cfg.CertificateFile != "" || cfg.KeyFile != ""
	if !encrypted && !address.IP.IsLoopback() {
		return nil, fmt.Errorf("the API on %s would send prompts unencrypted, pass --api-certificate and --api-certificate-key", cfg.Listen)
	}
	var certificate tls.Certificate
	if encrypted {
		if certificate, err = tls.LoadX509KeyPair(cfg.CertificateFile, cfg.KeyFile); err != nil {
			return nil, fmt.Errorf("load API certificate: %w", err)
		}
	}
	listener, err := net.ListenTCP("tcp", address)
	if err != nil {
		return nil, fmt.Errorf("listen for API requests: %w", err)
	}
	if !encrypted {
		return listener, nil
	}
	return tls.NewListener(listener, &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{certificate},
		NextProtos:   []string{"http/1.1"},
	}), nil
}
