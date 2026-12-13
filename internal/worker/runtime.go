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
)

const (
	stableRuntimePeriod = time.Minute
	maxDetailBytes      = 256
)

func superviseRuntime(ctx context.Context, cfg config.Engine, model *tesserav1.Model, board *statusBoard, work *executor, retry Backoff, logger *slog.Logger) error {
	failures := 0
	for {
		started := time.Now()
		e, err := engine.Start(ctx, cfg, logger)
		if ctx.Err() != nil {
			if err == nil {
				e.Stop()
			}
			return nil
		}
		if err != nil && failures == 0 {
			return err
		}
		if err == nil {
			logger.Info("engine ready", "pid", e.PID(), "load", e.LoadDuration().Round(time.Millisecond))
			err = monitorEngine(ctx, e, cfg, model, board, work)
			work.withdraw()
			e.Stop()
			if ctx.Err() != nil {
				return nil
			}
		}
		if time.Since(started) > stableRuntimePeriod {
			failures = 0
		}
		failures++
		delay := retry.delay(failures)
		logger.Error("engine failed", "error", err, "retry_in", delay.Round(time.Millisecond))
		board.update(func(status *tesserav1.WorkerStatus) {
			status.Health = tesserav1.RuntimeHealth_RUNTIME_HEALTH_FAILED
			status.HealthDetail = shortDetail(err)
			status.BusySlots = nil
			status.TotalSlots = 0
			status.Models = nil
		})
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(delay):
		}
	}
}

func monitorEngine(ctx context.Context, e *engine.Engine, cfg config.Engine, model *tesserav1.Model, board *statusBoard, work *executor) error {
	properties := e.Properties()
	loaded := proto.CloneOf(model)
	loaded.Quantization = properties.Quantization
	loaded.ContextPerSlot = uint32(properties.ContextPerSlot)
	work.use(e.Client(), loaded.Sha256, properties.Slots)
	board.update(func(status *tesserav1.WorkerStatus) {
		status.Health = tesserav1.RuntimeHealth_RUNTIME_HEALTH_READY
		status.HealthDetail = ""
		status.TotalSlots = uint32(properties.Slots)
		status.Models = []*tesserav1.Model{loaded}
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

func refreshMemory(board *statusBoard) {
	memory, err := hardware.ReadMemoryStatus()
	board.update(func(status *tesserav1.WorkerStatus) {
		status.AvailableMemoryBytes = nil
		status.MemoryPressure = ""
		if err == nil {
			status.AvailableMemoryBytes = memory.AvailableBytes
			status.MemoryPressure = memory.Pressure
		}
	})
}

func shortDetail(err error) string {
	line, _, _ := strings.Cut(err.Error(), "\n")
	return strings.ToValidUTF8(line[:min(len(line), maxDetailBytes)], "")
}
