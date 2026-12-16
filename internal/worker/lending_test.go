package worker

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
	"github.com/darved2305/Tessera/internal/coordinator"
	"github.com/darved2305/Tessera/internal/hardware"
	"github.com/darved2305/Tessera/internal/owner"
)

const finishTime = 3 * time.Second

type lentWorker struct {
	*testWorker
	lender    *lender
	directory string
	idle      atomic.Int64
	cpu       atomic.Int64
	broken    atomic.Bool
	cpuBroken atomic.Bool
}

func lend(t *testing.T, wire *network, id string, rules owner.Rules, options ...func(*link)) *lentWorker {
	t.Helper()
	w := &lentWorker{directory: t.TempDir()}
	w.idle.Store(int64(time.Hour))
	ctx, stop := context.WithCancel(t.Context())
	finished := make(chan struct{})
	w.testWorker = startWorker(t, wire, id, "1", append(options, func(l *link) {
		config := Lending{Directory: w.directory, Rules: rules, CheckInterval: 100 * time.Millisecond, InputInterval: 500 * time.Millisecond,
			CPUWindow: 5 * time.Second, FinishTimeout: finishTime, QuietTimeout: 250 * time.Millisecond}
		w.lender = newLender(config, owner.NewReporter(w.directory, id), 0, l.work, l.board, discard())
		w.lender.signals = signals{
			idle: func(context.Context) (time.Duration, error) {
				if w.broken.Load() {
					return 0, errors.New("unreadable")
				}
				return time.Duration(w.idle.Load()), nil
			},
			otherCPU: func(ctx context.Context, window time.Duration, _ []int) (float64, error) {
				if w.cpuBroken.Load() {
					return 0, errors.New("unreadable")
				}
				return float64(w.cpu.Load()), pause(ctx, window.Seconds())
			},
			memory: func() (hardware.MemoryStatus, error) { return hardware.MemoryStatus{Pressure: "warning"}, nil },
		}
		if err := w.lender.prepare(ctx); err != nil {
			t.Fatal(err)
		}
		go func() {
			w.lender.run(ctx)
			close(finished)
		}()
	})...)
	t.Cleanup(func() { w.lender.reporter.Close() })
	w.cancel = func(leave context.CancelFunc) context.CancelFunc {
		return func() {
			stop()
			<-finished
			leave()
		}
	}(w.cancel)
	return w
}

func (w *lentWorker) pause(t *testing.T) {
	t.Helper()
	if _, err := owner.WritePause(w.directory, time.Time{}); err != nil {
		t.Fatal(err)
	}
}

func TestPausedWorkMovesWithoutUsingATry(t *testing.T) {
	for name, test := range map[string]struct {
		pausedAfter time.Duration
		stream      bool
		slow        bool
		moved       bool
		interrupted bool
	}{
		"stream before text":                 {500 * time.Millisecond, true, false, true, false},
		"whole answer already being written": {1500 * time.Millisecond, false, false, true, false},
		"visible stream finishes in time":    {1500 * time.Millisecond, true, false, false, false},
		"visible stream that takes too long": {1500 * time.Millisecond, true, true, false, true},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var wire network
				c := startCluster(t, &wire)
				defer c.stop()
				runner := &scriptedRunner{prefill: time.Second, perToken: 100 * time.Millisecond}
				tokens := 20
				if test.slow {
					tokens = 200
				}
				lent := lend(t, &wire, "lent", owner.Rules{}, running(runner, 1))
				c.expect(t, "lent", connected)
				result := make(chan reply, 1)
				go func() { result <- ask(t.Context(), c, uint32(tokens), test.stream) }()
				synctest.Wait()
				backup := &scriptedRunner{}
				other := startWorker(t, &wire, "other", "1", running(backup, 1))
				c.expect(t, "other", connected)
				time.Sleep(test.pausedAfter)
				lent.pause(t)
				paused := time.Now()
				r := <-result
				if test.interrupted {
					if !errors.Is(r.err, coordinator.ErrInterrupted) || backup.started.Load() != 0 || r.visible == "" {
						t.Fatalf("got %+v", r)
					}
					if took := time.Since(paused); took < finishTime || took > finishTime+200*time.Millisecond {
						t.Fatalf("a visible answer was cut after %v", took)
					}
				} else if r.err != nil || r.visible+r.answer.Text != expected(tokens) || r.answer.Attempts != 1 || (r.answer.Worker == "other") != test.moved {
					t.Fatalf("got %+v", r)
				}
				time.Sleep(200 * time.Millisecond)
				synctest.Wait()
				if runner.running.Load() != 0 {
					t.Fatal("the paused computer is still working")
				}
				worker := c.expect(t, "lent", connected)
				if worker.Available || !worker.Status.Paused || worker.Status.TotalSlots != 0 {
					t.Fatalf("got %v", worker)
				}
				lent.leave(t)
				other.leave(t)
			})
		})
	}
}

func TestManyPausesNeverFailARequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var wire network
		c := startClusterWith(t, &wire, "fastest_finish", time.Hour)
		defer c.stop()
		runner := &scriptedRunner{prefill: 2 * time.Second, perToken: 100 * time.Millisecond}
		lent := lend(t, &wire, "lent", owner.Rules{}, running(runner, 1))
		c.expect(t, "lent", connected)
		result := make(chan reply, 1)
		go func() { result <- ask(t.Context(), c, 20, false) }()
		for range 10 {
			time.Sleep(3 * time.Second)
			lent.pause(t)
			time.Sleep(time.Second)
			if _, err := owner.RemovePause(lent.directory); err != nil {
				t.Fatal(err)
			}
		}
		if r := <-result; r.err != nil || r.answer.Text != expected(20) || r.answer.Attempts != 1 || runner.started.Load() != 11 {
			t.Fatalf("got %+v after %d starts", r, runner.started.Load())
		}
		lent.leave(t)
	})
}

func TestBusyEngineDoesNotBreakThePausedStatus(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var wire network
		c := startCluster(t, &wire)
		defer c.stop()
		lent := lend(t, &wire, "lent", owner.Rules{}, running(&scriptedRunner{}, 2))
		first := c.expect(t, "lent", connected)
		lent.link.board.update(func(status *tesserav1.WorkerStatus) {
			busy := uint32(2)
			status.BusySlots = &busy
		})
		lent.pause(t)
		time.Sleep(10 * time.Second)
		if worker := c.expect(t, "lent", connected); worker.SessionId != first.SessionId || !worker.Status.Paused {
			t.Fatalf("the paused worker lost its session: %v", worker)
		}
		lent.leave(t)
	})
}

func TestOwnerUseStopsAndRestartsLending(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var wire network
		c := startCluster(t, &wire)
		defer c.stop()
		rules := owner.Rules{IdleAfter: 5 * time.Minute, BusyCPUPercent: 25}
		lent := lend(t, &wire, "lent", rules, running(&scriptedRunner{}, 1))
		paused := func(want bool, why string) {
			t.Helper()
			if got := c.expect(t, "lent", connected).Status.Paused; got != want {
				t.Fatalf("%s: paused is %v", why, got)
			}
		}
		paused(true, "before processor use is known")
		time.Sleep(6 * time.Second)
		paused(false, "idle")
		for name, use := range map[string]struct {
			begin, end func()
			within     time.Duration
		}{
			"input":                 {func() { lent.idle.Store(int64(time.Millisecond)) }, func() { lent.idle.Store(int64(time.Hour)) }, 700 * time.Millisecond},
			"build":                 {func() { lent.cpu.Store(80) }, func() { lent.cpu.Store(5) }, 11 * time.Second},
			"broken processor read": {func() { lent.cpuBroken.Store(true) }, func() { lent.cpuBroken.Store(false) }, 11 * time.Second},
			"broken read":           {func() { lent.broken.Store(true) }, func() { lent.broken.Store(false) }, 700 * time.Millisecond},
		} {
			use.begin()
			time.Sleep(use.within)
			paused(true, name)
			use.end()
			time.Sleep(rules.IdleAfter - 10*time.Second)
			paused(true, name+" ended a short while ago")
			time.Sleep(30 * time.Second)
			paused(false, name+" ended long ago")
		}
		lent.leave(t)
	})
}

func TestPauseHoldsBackTheEngine(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		directory := t.TempDir()
		board := newStatusBoard(&tesserav1.WorkerStatus{})
		l := newLender(Lending{Directory: directory, CheckInterval: 100 * time.Millisecond, FinishTimeout: finishTime}, owner.NewReporter(directory, "a"), 0, newExecutor(board, discard()), board, discard())
		defer l.reporter.Close()
		if _, err := owner.WritePause(directory, time.Now().Add(time.Minute)); err != nil {
			t.Fatal(err)
		}
		if err := l.prepare(t.Context()); err != nil {
			t.Fatal(err)
		}
		ctx, stop := context.WithCancel(t.Context())
		go l.run(ctx)
		began := time.Now()
		lent, _, allowed := l.await(ctx)
		if waited := time.Since(began); !allowed || waited < time.Minute || waited > time.Minute+200*time.Millisecond {
			t.Fatalf("the engine was allowed after %v", waited)
		}
		if _, err := owner.WritePause(directory, time.Time{}); err != nil {
			t.Fatal(err)
		}
		<-lent.Done()
		if !returning(lent) {
			t.Fatalf("ended with %v", context.Cause(lent))
		}
		stop()
		if _, _, allowed := l.await(ctx); allowed {
			t.Fatal("the engine was allowed after the worker stopped")
		}
		synctest.Wait()
	})
}
