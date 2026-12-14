package worker

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
)

func TestParseUntil(t *testing.T) {
	zone := time.FixedZone("IST", 5*3600+1800)
	now := time.Date(2026, 12, 14, 17, 30, 15, 0, zone)
	for value, want := range map[string]time.Time{
		"90m":                       now.Add(90 * time.Minute),
		"1h30m15s":                  now.Add(90*time.Minute + 15*time.Second),
		"18:00":                     time.Date(2026, 12, 14, 18, 0, 0, 0, zone),
		"17:30:16":                  time.Date(2026, 12, 14, 17, 30, 16, 0, zone),
		"17:30:15":                  time.Date(2026, 12, 15, 17, 30, 15, 0, zone),
		"09:00":                     time.Date(2026, 12, 15, 9, 0, 0, 0, zone),
		"00:00":                     time.Date(2026, 12, 15, 0, 0, 0, 0, zone),
		"2026-12-14T18:00:00Z":      time.Date(2026, 12, 14, 18, 0, 0, 0, time.UTC),
		"2026-12-14T18:00:00+05:30": time.Date(2026, 12, 14, 18, 0, 0, 0, zone),
	} {
		got, err := ParseUntil(value, now)
		if err != nil || !got.Equal(want) {
			t.Errorf("%q: got %v, %v, want %v", value, got, err, want)
		}
	}
	for _, value := range []string{"", "0s", "-5m", "25:00", "18:60", "6pm", "18", "tomorrow", "2026-12-14T17:00:00+05:30", "2026-12-14T12:00:15Z", "18:00 ", " 18:00"} {
		if got, err := ParseUntil(value, now); err == nil {
			t.Errorf("%q was accepted as %v", value, got)
		}
	}
}

func TestParseUntilCarriesNoMonotonicReading(t *testing.T) {
	// A monotonic reading would make comparisons ignore time spent asleep.
	got, err := ParseUntil("1h", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if got != got.Round(0) {
		t.Fatal("the end time keeps a monotonic clock reading")
	}
}

func TestEndTimeStopsTheWorker(t *testing.T) {
	ctx, stop := context.WithCancelCause(t.Context())
	end := &endTime{at: time.Now().Add(50 * time.Millisecond).Round(0), stop: stop}
	if end.reached() {
		t.Fatal("reached before the end time")
	}
	status := end.report(&tesserav1.WorkerStatus{})
	if status.LeavesInMs == nil || *status.LeavesInMs == 0 || *status.LeavesInMs > 50 {
		t.Fatalf("reported %v ms left", status.LeavesInMs)
	}
	go end.watch(ctx)
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("the worker was not stopped at its end time")
	}
	if !errors.Is(context.Cause(ctx), errEndTime) {
		t.Fatalf("stopped with %v", context.Cause(ctx))
	}
	if left := end.report(&tesserav1.WorkerStatus{}).GetLeavesInMs(); left != 0 {
		t.Fatalf("reported %d ms left after the end time", left)
	}
}

func TestEndTimeIsCheckedAgainstTheWallClock(t *testing.T) {
	// After the computer sleeps, timers fire late but the wall clock has
	// moved on. A wall time already behind us must count as reached even
	// though no timer has fired.
	_, stop := context.WithCancelCause(t.Context())
	end := &endTime{at: time.Now().Add(-time.Second).Round(0), stop: stop}
	if !end.reached() {
		t.Fatal("an end time in the past was not reached")
	}
	var none *endTime
	if none.reached() || none.report(&tesserav1.WorkerStatus{}).LeavesInMs != nil {
		t.Fatal("a worker without an end time reported one")
	}
}

// testHeartbeat is the heartbeat interval startCluster gives workers.
const testHeartbeat = 2 * time.Second

func TestWorkRunningPastTheEndTimeIsCut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var wire network
		c := startCluster(t, &wire)
		defer c.stop()
		ctx, cancel := context.WithCancelCause(t.Context())
		end := &endTime{at: time.Now().Add(5 * time.Second).Round(0), stop: cancel}
		// The owner starts something heavy: the worker last measured 1,000
		// tokens a second but now writes one a second, so the coordinator
		// places work that cannot finish in time. Only the heartbeat check
		// watches the end time.
		runner := &scriptedRunner{perToken: time.Second}
		w := startWorkerIn(t, ctx, cancel, &wire, "lent", "1", running(runner, 1), func(l *link) {
			l.end = end
			l.release = releaseFor(ctx, l.work, time.Hour, func() {}, discard())
			l.board.update(func(status *tesserav1.WorkerStatus) {
				status.Speeds = []*tesserav1.Speed{{Concurrency: 1, PromptTokensPerSecond: 1000, GenerationTokensPerSecond: 1000}}
			})
		})
		c.expect(t, "lent", connected)
		r := ask(t.Context(), c, 60, true)
		if r.err == nil || r.visible == expected(60) {
			t.Fatalf("work ran past the owner's end time: %+v", r)
		}
		if over := time.Since(end.at); over < 0 || over > testHeartbeat {
			t.Fatalf("the work was cut %v after the end time", over)
		}
		if err := <-w.finished; err != nil {
			t.Fatal(err)
		}
		if !errors.Is(context.Cause(ctx), errEndTime) {
			t.Fatalf("the worker stopped because of %v", context.Cause(ctx))
		}
		synctest.Wait()
		if runner.running.Load() != 0 {
			t.Fatal("the engine kept working after the machine was returned")
		}
		if _, still := c.workers(t)["lent"]; still {
			t.Fatal("the worker did not leave the cluster")
		}
	})
}

func TestWorkerAsleepPastItsEndTimeDoesNotReconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var wire network
		c := startCluster(t, &wire)
		defer c.stop()
		ctx, cancel := context.WithCancelCause(t.Context())
		// No timer watches the end time, as after a sleep that outlasted it.
		w := startWorkerIn(t, ctx, cancel, &wire, "lent", "1", func(l *link) {
			l.end = &endTime{at: time.Now().Add(10 * time.Second).Round(0), stop: cancel}
		})
		first := c.expect(t, "lent", connected)
		listener := wire.listener
		wire.disconnect()
		time.Sleep(20 * time.Second)
		wire.attach(listener)
		select {
		case err := <-w.finished:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(time.Minute):
			t.Fatal("the worker kept trying to rejoin after its end time")
		}
		// Rejoining even briefly would open a new session, after which the
		// worker would leave and be forgotten.
		if last := c.workers(t)["lent"]; last == nil || last.SessionId != first.SessionId || last.State == connected {
			t.Fatalf("the worker rejoined after its end time: %v", last)
		}
		if !errors.Is(context.Cause(ctx), errEndTime) {
			t.Fatalf("the worker stopped because of %v", context.Cause(ctx))
		}
	})
}
