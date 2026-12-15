package worker

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
	"github.com/darved2305/Tessera/internal/coordinator"
	"github.com/darved2305/Tessera/internal/engine"
	"github.com/darved2305/Tessera/internal/memory"
	"github.com/darved2305/Tessera/internal/prefix"
)

type scriptedRunner struct {
	prefill, perToken time.Duration
	failure           error
	running, peak     atomic.Int32
	started, stopped  atomic.Int32
}

func (r *scriptedRunner) Chat(ctx context.Context, request engine.ChatRequest, emit func(string) error) (engine.Result, error) {
	r.started.Add(1)
	now := r.running.Add(1)
	defer r.running.Add(-1)
	defer r.stopped.Add(1)
	for peak := r.peak.Load(); now > peak && !r.peak.CompareAndSwap(peak, now); peak = r.peak.Load() {
	}
	if err := pause(ctx, r.prefill.Seconds()); err != nil {
		return engine.Result{}, err
	}
	if r.failure != nil {
		return engine.Result{}, r.failure
	}
	for token := range request.MaxTokens {
		if err := emit(fmt.Sprintf("%d ", token)); err != nil {
			return engine.Result{}, err
		}
		if err := pause(ctx, r.perToken.Seconds()); err != nil {
			return engine.Result{}, err
		}
	}
	result := engine.Result{FinishReason: "stop"}
	result.Timings.GeneratedTokens = request.MaxTokens
	return result, nil
}

func running(runner chatRunner, slots int) func(*link) {
	return func(l *link) {
		l.work.use(runner, "digest", slots)
		l.board.update(func(status *tesserav1.WorkerStatus) {
			status.TotalSlots = uint32(slots)
			status.Models = []*tesserav1.Model{{Name: "model", Sha256: "digest"}}
		})
		l.release = func() {
			l.work.waitIdle(time.Hour)
		}
	}
}

type reply struct {
	answer  coordinator.Answer
	visible string
	err     error
}

func ask(ctx context.Context, c *cluster, tokens uint32, stream bool) reply {
	var r reply
	r.answer, r.err = c.coordinator.Generate(ctx, coordinator.Request{Model: "model", MaxTokens: tokens, Stream: stream}, func(_ string, _ int, output *tesserav1.Output) error {
		r.visible += output.Text
		return nil
	})
	return r
}

func expected(tokens int) string {
	var text strings.Builder
	for token := range tokens {
		fmt.Fprintf(&text, "%d ", token)
	}
	return text.String()
}

func TestManyRequestsNeverExceedSlots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var wire network
		c := startCluster(t, &wire)
		defer c.stop()
		runners := make([]*scriptedRunner, 3)
		var workers []*testWorker
		for i := range runners {
			runners[i] = &scriptedRunner{prefill: 50 * time.Millisecond, perToken: 10 * time.Millisecond}
			workers = append(workers, startWorker(t, &wire, fmt.Sprint("w", i), "1", running(runners[i], i+1)))
			c.expect(t, fmt.Sprint("w", i), connected)
		}
		var group sync.WaitGroup
		for i := range 100 {
			group.Go(func() {
				if r := ask(t.Context(), c, 10, i%2 == 0); r.err != nil || r.visible+r.answer.Text != expected(10) || r.answer.Attempts != 1 {
					t.Errorf("request %d: %+v", i, r)
				}
			})
		}
		group.Wait()
		total := int32(0)
		for i, runner := range runners {
			if peak := runner.peak.Load(); peak != int32(i+1) {
				t.Errorf("worker with %d slots ran %d requests at once", i+1, peak)
			}
			total += runner.started.Load()
		}
		if total != 100 {
			t.Errorf("100 requests caused %d executions", total)
		}
		for _, w := range workers {
			w.leave(t)
		}
	})
}

func TestWorkerLossBeforeAndAfterVisibleText(t *testing.T) {
	for name, test := range map[string]struct {
		lostAfter time.Duration
		stream    bool
		retried   bool
	}{
		"before text":             {500 * time.Millisecond, true, true},
		"after text":              {1500 * time.Millisecond, true, false},
		"after text not streamed": {1500 * time.Millisecond, false, true},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var wire, failing network
				c := startCluster(t, &wire)
				defer c.stop()
				failing.attach(wire.listener)
				lost := &scriptedRunner{prefill: time.Second, perToken: 100 * time.Millisecond}
				first := startWorker(t, &failing, "a", "1", running(lost, 1))
				c.expect(t, "a", connected)
				result := make(chan reply, 1)
				go func() { result <- ask(t.Context(), c, 20, test.stream) }()
				synctest.Wait()
				backup := &scriptedRunner{perToken: time.Millisecond}
				second := startWorker(t, &wire, "b", "1", running(backup, 1))
				c.expect(t, "b", connected)

				time.Sleep(test.lostAfter)
				failing.disconnect()
				r := <-result
				if test.retried && (r.err != nil || r.visible+r.answer.Text != expected(20) || r.answer.Worker != "b" || r.answer.Attempts != 2) {
					t.Fatalf("request was not retried cleanly: %+v", r)
				}
				if !test.retried && (!errors.Is(r.err, coordinator.ErrInterrupted) || backup.started.Load() != 0 || r.visible == "") {
					t.Fatalf("a visible answer must end as interrupted: %+v, backup ran %d times", r, backup.started.Load())
				}
				synctest.Wait()
				if lost.running.Load() != 0 {
					t.Fatal("the lost worker kept generating")
				}
				first.leave(t)
				second.leave(t)
			})
		})
	}
}

func TestCancelledRequestStopsWorkAndFreesSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var wire network
		c := startCluster(t, &wire)
		defer c.stop()
		runner := &scriptedRunner{perToken: 100 * time.Millisecond}
		w := startWorker(t, &wire, "a", "1", running(runner, 1))
		c.expect(t, "a", connected)
		ctx, cancel := context.WithTimeout(t.Context(), 550*time.Millisecond)
		defer cancel()
		if r := ask(ctx, c, 1000, true); !errors.Is(r.err, context.DeadlineExceeded) || r.visible == "" {
			t.Fatalf("got %+v", r)
		}
		started := time.Now()
		if r := ask(t.Context(), c, 1, true); r.err != nil {
			t.Fatal(r.err)
		}
		if waited := time.Since(started); waited > 500*time.Millisecond {
			t.Fatalf("the slot was free after %v", waited)
		}
		w.leave(t)
	})
}

func TestQueueIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var wire network
		c := startCluster(t, &wire)
		defer c.stop()
		if r := ask(t.Context(), c, 1, true); !errors.Is(r.err, coordinator.ErrNoWorker) {
			t.Fatalf("got %v without workers", r.err)
		}
		w := startWorker(t, &wire, "a", "1", running(&scriptedRunner{prefill: time.Minute}, 1))
		c.expect(t, "a", connected)
		results := make(chan error, 200)
		for range 200 {
			go func() { results <- ask(t.Context(), c, 1, true).err }()
		}
		counts := map[string]int{}
		for range 200 {
			switch err := <-results; {
			case err == nil:
				counts["completed"]++
			case errors.Is(err, coordinator.ErrQueueFull):
				counts["refused"]++
			case errors.Is(err, coordinator.ErrQueueTimeout):
				counts["timed out"]++
			default:
				t.Fatal(err)
			}
		}
		if counts["completed"] != 1 || counts["refused"] != 99 || counts["timed out"] != 100 {
			t.Fatalf("unexpected outcomes: %v", counts)
		}
		w.leave(t)
	})
}

func TestStalledReaderAffectsOnlyItself(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var wire network
		c := startCluster(t, &wire)
		defer c.stop()
		w := startWorker(t, &wire, "a", "1", running(&scriptedRunner{}, 2))
		session := c.expect(t, "a", connected).SessionId
		resume := make(chan struct{})
		stalled := make(chan error, 1)
		go func() {
			_, err := c.coordinator.Generate(t.Context(), coordinator.Request{Model: "model", MaxTokens: 50_000, Stream: true}, func(string, int, *tesserav1.Output) error {
				<-resume
				return nil
			})
			stalled <- err
		}()
		time.Sleep(time.Minute)
		for range 10 {
			if r := ask(t.Context(), c, 100, true); r.err != nil || r.visible != expected(100) {
				t.Fatalf("another request was affected: %v", r.err)
			}
		}
		if c.expect(t, "a", connected).SessionId != session {
			t.Fatal("a stalled reader broke the worker session")
		}
		close(resume)
		if err := <-stalled; err != nil {
			t.Fatal(err)
		}
		w.leave(t)
	})
}

func TestDrainingWorkerFinishesItsRequests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var wire network
		c := startCluster(t, &wire)
		defer c.stop()
		first := &scriptedRunner{perToken: time.Second}
		a := startWorker(t, &wire, "a", "1", running(first, 2))
		c.expect(t, "a", connected)
		result := make(chan reply, 1)
		go func() { result <- ask(t.Context(), c, 60, true) }()
		time.Sleep(time.Second)
		a.cancel()
		c.expect(t, "a", draining)
		b := startWorker(t, &wire, "b", "1", running(&scriptedRunner{}, 1))
		c.expect(t, "b", connected)
		if r := ask(t.Context(), c, 1, true); r.err != nil || r.answer.Worker != "b" {
			t.Fatalf("a draining worker received new work: %+v", r)
		}
		if r := <-result; r.err != nil || r.visible != expected(60) {
			t.Fatalf("draining cut off a request: %v", r.err)
		}
		if err := <-a.finished; err != nil {
			t.Fatal(err)
		}
		b.leave(t)
	})
}

func TestEngineFailures(t *testing.T) {
	for name, test := range map[string]struct {
		failure  error
		want     error
		attempts int
	}{
		"crash":            {errors.New("connection reset"), coordinator.ErrAttemptFailed, 2},
		"rejected request": {&engine.StatusError{Status: 400, Message: "context is too small"}, coordinator.ErrInvalidRequest, 1},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var wire network
				c := startCluster(t, &wire)
				defer c.stop()
				runner := &scriptedRunner{failure: test.failure}
				w := startWorker(t, &wire, "a", "1", running(runner, 1))
				c.expect(t, "a", connected)
				if r := ask(t.Context(), c, 1, true); !errors.Is(r.err, test.want) || int(runner.started.Load()) != test.attempts {
					t.Fatalf("got %v after %d executions", r.err, runner.started.Load())
				}
				w.leave(t)
			})
		})
	}
}

func TestOnlyWorkerRecoversAfterEngineRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var wire network
		c := startCluster(t, &wire)
		defer c.stop()
		w := startWorker(t, &wire, "a", "1", running(&scriptedRunner{failure: errors.New("engine crashed")}, 1))
		c.expect(t, "a", connected)
		w.link.work.withdraw()
		result := make(chan reply, 1)
		go func() { result <- ask(t.Context(), c, 5, true) }()
		time.Sleep(7 * time.Second)
		w.link.work.use(&scriptedRunner{}, "digest", 1)
		if r := <-result; r.err != nil || r.visible != expected(5) {
			t.Fatalf("got %+v", r)
		}
		w.leave(t)
	})
}

func TestSameNameWithDifferentWeightsIsAmbiguous(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var wire network
		c := startCluster(t, &wire)
		defer c.stop()
		a := startWorker(t, &wire, "a", "1", running(&scriptedRunner{}, 1))
		b := startWorker(t, &wire, "b", "1", running(&scriptedRunner{}, 1), func(l *link) {
			l.work.use(&scriptedRunner{}, "other", 1)
			l.board.update(func(status *tesserav1.WorkerStatus) { status.Models[0].Sha256 = "other" })
		})
		c.expect(t, "a", connected)
		c.expect(t, "b", connected)
		if r := ask(t.Context(), c, 1, true); !errors.Is(r.err, coordinator.ErrAmbiguousModel) {
			t.Fatalf("got %v", r.err)
		}
		for range 4 {
			answer, err := c.coordinator.Generate(t.Context(), coordinator.Request{Model: "other", MaxTokens: 1}, nil)
			if err != nil || answer.Worker != "b" {
				t.Fatalf("got %+v, %v", answer, err)
			}
		}
		a.leave(t)
		b.leave(t)
	})
}

func TestWorkerRefusesAModelItNoLongerRuns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var wire network
		c := startCluster(t, &wire)
		defer c.stop()
		swapped := &scriptedRunner{}
		a := startWorker(t, &wire, "a", "1", running(swapped, 1))
		c.expect(t, "a", connected)
		a.link.work.use(swapped, "replaced", 1)
		b := startWorker(t, &wire, "b", "1", running(&scriptedRunner{}, 1))
		c.expect(t, "b", connected)
		if r := ask(t.Context(), c, 3, true); r.err != nil || r.answer.Worker != "b" || r.answer.Attempts != 1 {
			t.Fatalf("got %+v", r)
		}
		if swapped.started.Load() != 0 {
			t.Fatal("a request ran on different weights")
		}
		a.leave(t)
		b.leave(t)
	})
}

func TestRequestWaitsForARestartingWorker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var wire network
		c := startCluster(t, &wire)
		defer c.stop()
		first := startWorker(t, &wire, "a", "1", running(&scriptedRunner{}, 1))
		c.expect(t, "a", connected)
		first.leave(t)
		result := make(chan reply, 1)
		go func() { result <- ask(t.Context(), c, 3, true) }()
		time.Sleep(10 * time.Second)
		second := startWorker(t, &wire, "a", "2", running(&scriptedRunner{}, 1))
		if r := <-result; r.err != nil || r.visible != expected(3) {
			t.Fatalf("got %+v", r)
		}
		second.leave(t)
		time.Sleep(2 * time.Hour)
		if r := ask(t.Context(), c, 1, true); !errors.Is(r.err, coordinator.ErrNoWorker) {
			t.Fatalf("a model unseen for hours returned %v", r.err)
		}
	})
}

type forwardRunner struct {
	scriptedRunner
	events []engine.ForwardEvent
	pause  time.Duration
}

func (r *forwardRunner) Forward(ctx context.Context, request engine.ForwardRequest, emit func(engine.ForwardEvent) error) (engine.Result, error) {
	r.started.Add(1)
	for _, event := range r.events {
		if err := emit(event); err != nil {
			return engine.Result{}, err
		}
		if err := pause(ctx, r.pause.Seconds()); err != nil {
			return engine.Result{}, err
		}
	}
	return engine.Result{FinishReason: "end_turn"}, nil
}

func TestForwardedRequestRetriesUntilContentIsVisible(t *testing.T) {
	script := []engine.ForwardEvent{{Data: []byte(`{"n":1}`)}, {Data: []byte(`{"n":2}`), Visible: true}, {Data: []byte(`{"n":3}`)}}
	for name, test := range map[string]struct {
		lostAfter time.Duration
		retried   bool
	}{"before content": {500 * time.Millisecond, true}, "after content": {1500 * time.Millisecond, false}} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var wire, failing network
				c := startCluster(t, &wire)
				defer c.stop()
				failing.attach(wire.listener)
				first := startWorker(t, &failing, "a", "1", running(&forwardRunner{events: script, pause: time.Second}, 1))
				c.expect(t, "a", connected)
				var received string
				finished := make(chan error, 1)
				go func() {
					_, err := c.coordinator.Generate(t.Context(), coordinator.Request{Model: "model", MaxTokens: 5, Stream: true, API: tesserav1.API_API_MESSAGES, EncodedBody: []byte(`{}`), Body: map[string]any{}},
						func(_ string, _ int, output *tesserav1.Output) error {
							received += string(output.Event)
							return nil
						})
					finished <- err
				}()
				synctest.Wait()
				second := startWorker(t, &wire, "b", "1", running(&forwardRunner{events: script}, 1))
				c.expect(t, "b", connected)
				time.Sleep(test.lostAfter)
				failing.disconnect()
				err := <-finished
				if test.retried && (err != nil || received != `{"n":1}{"n":2}{"n":3}`) {
					t.Fatalf("got %q, %v", received, err)
				}
				if !test.retried && (!errors.Is(err, coordinator.ErrInterrupted) || received != `{"n":1}{"n":2}`) {
					t.Fatalf("got %q, %v", received, err)
				}
				first.leave(t)
				second.leave(t)
			})
		})
	}
}

func TestWorkerLearnsItsRealSpeed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var wire network
		c := startCluster(t, &wire)
		defer c.stop()
		w := startWorker(t, &wire, "a", "1", running(Simulation{1000, 50}, 1), func(l *link) {
			l.work.trust([]*tesserav1.Speed{{Concurrency: 1, PromptTokensPerSecond: 100, GenerationTokensPerSecond: 5}}, 20)
		})
		c.expect(t, "a", connected)
		for range 30 {
			request := coordinator.Request{Model: "model", MaxTokens: 100, Messages: []*tesserav1.ChatMessage{{Role: "user", Content: strings.Repeat("word ", 500)}}}
			if _, err := c.coordinator.Generate(t.Context(), request, nil); err != nil {
				t.Fatal(err)
			}
		}
		speed := c.expect(t, "a", connected).Status.Speeds[0]
		if speed.GenerationTokensPerSecond < 45 || speed.PromptTokensPerSecond < 800 {
			t.Fatalf("after 30 requests the worker still reports %v", speed)
		}
		w.leave(t)
	})
}

func TestForwardedAnswerWithoutContentIsDelivered(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var wire network
		c := startCluster(t, &wire)
		defer c.stop()
		w := startWorker(t, &wire, "a", "1", running(&forwardRunner{events: []engine.ForwardEvent{{Data: []byte(`{"start":1}`)}, {Data: []byte(`{"stop":1}`)}}}, 1))
		c.expect(t, "a", connected)
		var received string
		_, err := c.coordinator.Generate(t.Context(), coordinator.Request{Model: "model", MaxTokens: 5, Stream: true, API: tesserav1.API_API_MESSAGES, EncodedBody: []byte(`{}`), Body: map[string]any{}},
			func(_ string, _ int, output *tesserav1.Output) error {
				received += string(output.Event)
				return nil
			})
		if err != nil || received != `{"start":1}{"stop":1}` {
			t.Fatalf("got %q, %v", received, err)
		}
		w.leave(t)
	})
}

func TestDescribeResult(t *testing.T) {
	refused := &engine.StatusError{Status: 400, Message: "bad"}
	for name, test := range map[string]struct {
		err, stopped error
		want         tesserav1.Outcome
	}{
		"completed":                        {nil, nil, tesserav1.Outcome_OUTCOME_COMPLETED},
		"engine refused the request":       {refused, nil, tesserav1.Outcome_OUTCOME_INVALID},
		"refusal at the deadline":          {refused, context.DeadlineExceeded, tesserav1.Outcome_OUTCOME_INVALID},
		"engine failed":                    {errors.New("boom"), nil, tesserav1.Outcome_OUTCOME_FAILED},
		"cancelled":                        {errors.New("boom"), context.Canceled, tesserav1.Outcome_OUTCOME_FAILED},
		"engine error at the deadline":     {errors.New("connection reset"), context.DeadlineExceeded, tesserav1.Outcome_OUTCOME_DEADLINE_EXCEEDED},
		"engine reports a passed deadline": {fmt.Errorf("read: %w", context.DeadlineExceeded), nil, tesserav1.Outcome_OUTCOME_DEADLINE_EXCEEDED},
	} {
		if got := describeResult(engine.Result{}, test.err, test.stopped).Outcome; got != test.want {
			t.Errorf("%s: got %v, want %v", name, got, test.want)
		}
	}
}

type deadlineRunner struct{ calls atomic.Int32 }

func (r *deadlineRunner) Chat(ctx context.Context, _ engine.ChatRequest, emit func(string) error) (engine.Result, error) {
	r.calls.Add(1)
	if err := emit("partial "); err != nil {
		return engine.Result{}, err
	}
	return engine.Result{}, fmt.Errorf("engine: %w", context.DeadlineExceeded)
}

func TestWorkerDeadlineIsReportedAsATimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var wire network
		c := startCluster(t, &wire)
		defer c.stop()
		runner := &deadlineRunner{}
		w := startWorker(t, &wire, "a", "1", running(runner, 1))
		c.expect(t, "a", connected)
		r := ask(t.Context(), c, 10, true)
		if !errors.Is(r.err, context.DeadlineExceeded) || errors.Is(r.err, coordinator.ErrInterrupted) {
			t.Fatalf("a deadline the worker hit was reported as %v", r.err)
		}
		if runner.calls.Load() != 1 {
			t.Fatalf("a passed deadline was retried %d times", runner.calls.Load()-1)
		}
		w.leave(t)
	})
}

type resetRunner struct{}

func (resetRunner) Chat(ctx context.Context, _ engine.ChatRequest, emit func(string) error) (engine.Result, error) {
	if err := emit("partial "); err != nil {
		return engine.Result{}, err
	}
	<-ctx.Done()
	return engine.Result{}, errors.New("connection reset by peer")
}

func TestDeadlineIsRecognisedWhateverTheEngineSays(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var wire network
		c := startCluster(t, &wire)
		defer c.stop()
		w := startWorker(t, &wire, "a", "1", running(resetRunner{}, 1))
		c.expect(t, "a", connected)
		ctx, cancel := context.WithTimeout(t.Context(), 550*time.Millisecond+900*time.Microsecond)
		defer cancel()
		if r := ask(ctx, c, 10, true); !errors.Is(r.err, context.DeadlineExceeded) || errors.Is(r.err, coordinator.ErrInterrupted) {
			t.Fatalf("the worker's deadline was reported as %v", r.err)
		}
		w.leave(t)
	})
}

type forgetfulRunner struct {
	Simulation
	opened time.Time
	asked  prefix.Key
}

func (r *forgetfulRunner) Age() time.Duration { return time.Since(r.opened) }

func (r *forgetfulRunner) Find(key prefix.Key) memory.Place {
	r.asked = key
	return memory.Gone
}

func TestSlowAnswerIsNotMistakenForARestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var wire network
		c := startCluster(t, &wire)
		defer c.stop()
		runner := &forgetfulRunner{Simulation: Simulation{1000, 10}, opened: time.Now()}
		worker := startWorker(t, &wire, "mac", "1", running(runner, 1))
		c.expect(t, "mac", connected)
		messages := []*tesserav1.ChatMessage{{Role: "user", Content: strings.Repeat("word ", 50)}}
		ask := func() *tesserav1.Turn {
			t.Helper()
			if _, err := c.coordinator.Generate(t.Context(), coordinator.Request{Model: "model", Messages: messages, MaxTokens: 100}, nil); err != nil {
				t.Fatal(err)
			}
			messages = append(messages, &tesserav1.ChatMessage{Role: "assistant", Content: "ok"}, &tesserav1.ChatMessage{Role: "user", Content: "more"})
			listed, err := c.coordinator.ListTurns(t.Context(), nil)
			if err != nil {
				t.Fatal(err)
			}
			return listed.Turns[len(listed.Turns)-1]
		}
		if first := ask(); first.Cause != tesserav1.Cause_CAUSE_UNSPECIFIED {
			t.Fatalf("got %v", first)
		}
		if second := ask(); second.Cause != tesserav1.Cause_CAUSE_PUSHED_OUT || second.Number != 2 {
			t.Fatalf("got %v", second)
		}
		var chain prefix.Chain
		if want := chain.Add("user", strings.Repeat("word ", 50)); runner.asked != want.Key {
			t.Error("the worker was asked about another turn")
		}
		time.Sleep(time.Second)
		runner.opened = time.Now()
		if third := ask(); third.Cause != tesserav1.Cause_CAUSE_RESTARTED {
			t.Fatalf("got %v", third)
		}
		worker.leave(t)
	})
}
