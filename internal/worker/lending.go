package worker

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/darved2305/Tessera/internal/hardware"
	"github.com/darved2305/Tessera/internal/owner"
)

const criticalPressure = "critical"

type Lending struct {
	Directory     string
	Rules         owner.Rules
	CheckInterval time.Duration
	InputInterval time.Duration
	CPUWindow     time.Duration
	FinishTimeout time.Duration
	QuietTimeout  time.Duration
}

type signals struct {
	idle     func(context.Context) (time.Duration, error)
	otherCPU func(context.Context, time.Duration, []int) (float64, error)
	memory   func() (hardware.MemoryStatus, error)
}

func systemSignals() signals {
	return signals{idle: hardware.ReadIdleTime, otherCPU: hardware.ReadOtherCPU, memory: hardware.ReadMemoryStatus}
}

type lender struct {
	config   Lending
	signals  signals
	judge    *owner.Judge
	reporter *owner.Reporter
	work     *executor
	board    *statusBoard
	logger   *slog.Logger
	needed   uint64

	mu       sync.Mutex
	started  chan struct{}
	period   context.Context
	end      context.CancelCauseFunc
	holding  bool
	engine   int
	cpu      float64
	cpuKnown bool
	cpuErr   error

	reason   owner.Reason
	nextIdle time.Time
	idle     time.Duration
	idleErr  error
	idleAt   time.Time
	warned   string
}

func newLender(config Lending, reporter *owner.Reporter, neededBytes uint64, work *executor, board *statusBoard, logger *slog.Logger) *lender {
	return &lender{
		config:   config,
		signals:  systemSignals(),
		judge:    owner.NewJudge(config.Rules),
		reporter: reporter,
		work:     work,
		board:    board,
		logger:   logger,
		needed:   neededBytes,
		started:  make(chan struct{}),
		reason:   owner.Starting,
	}
}

func (l *lender) watchesUse() bool { return l.config.Rules.IdleAfter > 0 }

func (l *lender) prepare(ctx context.Context) error {
	if l.watchesUse() {
		if _, err := l.signals.idle(ctx); err != nil {
			return err
		}
	}
	l.work.pause()
	l.board.pause(true)
	l.check(ctx)
	return nil
}

func (l *lender) run(ctx context.Context) {
	var sampling sync.WaitGroup
	defer sampling.Wait()
	if l.watchesUse() {
		sampling.Go(func() { l.sampleCPU(ctx) })
	}
	ticker := time.NewTicker(l.config.CheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			l.check(ctx)
		}
	}
}

func (l *lender) check(ctx context.Context) {
	now := time.Now()
	pause, err := owner.ReadPause(l.config.Directory, now.Round(0))
	l.warn(err)
	reading := owner.Reading{Asked: pause != nil}
	if l.watchesUse() {
		l.read(ctx, now, &reading)
	}
	if ctx.Err() != nil {
		return
	}
	if reason := l.judge.Decide(now, reading); reason != l.reason {
		l.change(reason)
	}
	report := owner.Report{Reason: l.reason, Loaded: l.holdsEngine()}
	if l.reason != owner.Lending {
		report.Running = len(l.work.activeAttempts())
	}
	if pause != nil {
		report.Pause = pause.ID
	}
	l.warn(l.reporter.Write(report))
}

func (l *lender) warn(err error) {
	if err == nil {
		return
	}
	if text := err.Error(); text != l.warned {
		l.warned = text
		l.logger.Warn("owner controls", "error", err)
	}
}

func (l *lender) read(ctx context.Context, now time.Time, reading *owner.Reading) {
	if !now.Before(l.nextIdle) {
		l.idle, l.idleErr = l.signals.idle(ctx)
		l.idleAt, l.nextIdle = now, now.Add(l.config.InputInterval)
		if l.reason != owner.Lending && l.idleErr == nil {
			l.nextIdle = now.Add(min(max(l.config.Rules.IdleAfter-l.idle, l.config.InputInterval), l.config.CPUWindow))
		}
	}
	memory, memoryErr := l.signals.memory()
	l.mu.Lock()
	reading.OtherCPUPercent, reading.Known = l.cpu, l.cpuKnown
	err := errors.Join(l.idleErr, memoryErr, l.cpuErr)
	l.mu.Unlock()
	l.warn(err)
	reading.Failed = err != nil
	reading.Idle = l.idle + now.Sub(l.idleAt)
	reading.MemoryCritical = memory.Pressure == criticalPressure
	reading.NeededBytes = l.needed
	if memory.AvailableBytes != nil {
		reading.AvailableBytes = *memory.AvailableBytes
	}
}

func (l *lender) sampleCPU(ctx context.Context) {
	for ctx.Err() == nil {
		before := l.ownProcesses()
		started := time.Now()
		used, err := l.signals.otherCPU(ctx, l.config.CPUWindow, before)
		if slices.Equal(before, l.ownProcesses()) && ctx.Err() == nil {
			l.mu.Lock()
			l.cpu, l.cpuErr, l.cpuKnown = used, err, l.cpuKnown || err == nil
			l.mu.Unlock()
		}
		if err != nil {
			select {
			case <-ctx.Done():
			case <-time.After(l.config.CPUWindow - time.Since(started)):
			}
		}
	}
}

func (l *lender) ownProcesses() []int {
	own := []int{os.Getpid()}
	if engine := l.engineProcess(); engine != 0 {
		own = append(own, engine)
	}
	return own
}

func (l *lender) engineProcess() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.engine
}

func (l *lender) holdsEngine() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.holding
}

func (l *lender) letGo() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.holding, l.engine = false, 0
}

func (l *lender) setEngine(process int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.engine = process
}

func (l *lender) change(reason owner.Reason) {
	previous := l.reason
	l.reason = reason
	switch {
	case reason == owner.Lending:
		l.logger.Info("lending this computer")
		l.work.resume()
		l.board.pause(false)
		l.mu.Lock()
		l.period, l.end = context.WithCancelCause(context.Background())
		close(l.started)
		l.mu.Unlock()
	case previous == owner.Lending:
		began := time.Now()
		running := len(l.work.activeAttempts())
		l.work.pause()
		l.board.pause(true)
		finished := l.work.waitIdle(l.config.FinishTimeout)
		l.work.stopAll()
		l.mu.Lock()
		l.end(errReturned)
		l.started = make(chan struct{})
		l.mu.Unlock()
		l.logger.Info("gave the computer back to its owner", "reason", reason, "requests", running,
			"all_ended_in_time", finished, "took", time.Since(began).Round(time.Millisecond))
	default:
		l.logger.Info("not lending this computer", "reason", reason)
	}
}

func (l *lender) await(ctx context.Context) (context.Context, func(), bool) {
	for {
		l.mu.Lock()
		started := l.started
		l.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, nil, false
		case <-started:
		}
		l.mu.Lock()
		period := l.period
		l.holding = period.Err() == nil
		l.mu.Unlock()
		if period.Err() != nil {
			continue
		}
		lent, stop := context.WithCancelCause(ctx)
		detach := context.AfterFunc(period, func() { stop(errReturned) })
		return lent, func() {
			detach()
			stop(nil)
			l.letGo()
		}, true
	}
}

func returning(ctx context.Context) bool {
	cause := context.Cause(ctx)
	return errors.Is(cause, errReturned) || errors.Is(cause, errEndTime)
}
