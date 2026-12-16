package worker

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
)

func TestRetryDelayIsBoundedAndJittered(t *testing.T) {
	for failures, ceiling := range map[int]time.Duration{
		1: 250 * time.Millisecond, 2: 500 * time.Millisecond, 6: 8 * time.Second, 7: maxRetryDelay, 1000: maxRetryDelay,
	} {
		seen := make(map[time.Duration]bool)
		for range 200 {
			delay := testTiming.Retry.delay(failures)
			if delay < ceiling/2 || delay > ceiling {
				t.Fatalf("delay %v after %d failures is outside %v to %v", delay, failures, ceiling/2, ceiling)
			}
			seen[delay] = true
		}
		if len(seen) < 100 {
			t.Fatalf("only %d distinct delays after %d failures", len(seen), failures)
		}
	}
}

func TestIdentityIsCreatedOnce(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "state")
	ids := make([]string, 16)
	var group sync.WaitGroup
	for i := range ids {
		group.Go(func() {
			id, err := LoadOrCreateID(directory)
			if err != nil {
				t.Error(err)
			}
			ids[i] = id
		})
	}
	group.Wait()
	for _, id := range ids {
		if id == "" || id != ids[0] {
			t.Fatalf("processes disagree on the identity: %q", ids)
		}
	}
	files, err := os.ReadDir(directory)
	if err != nil || len(files) != 1 {
		t.Fatalf("got files %v, %v", files, err)
	}
}

func TestEmptyIdentityFileIsRejected(t *testing.T) {
	directory := t.TempDir()
	if err := os.WriteFile(filepath.Join(directory, "worker-id"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if id, err := LoadOrCreateID(directory); err == nil {
		t.Fatalf("got identity %q", id)
	}
}

func TestShortDetailKeepsOneBoundedLine(t *testing.T) {
	if got := shortDetail(errors.New("engine exited\nprivate log line")); got != "engine exited" {
		t.Fatalf("got %q", got)
	}
	if got := shortDetail(errors.New(strings.Repeat("世", 200))); len(got) > maxDetailBytes || strings.ContainsRune(got, '�') {
		t.Fatalf("got %d bytes ending in %q", len(got), got[len(got)-3:])
	}
}

func TestExecutorEnforcesItsOwnLimits(t *testing.T) {
	e := newExecutor(newStatusBoard(&tesserav1.WorkerStatus{}), discard())
	accepts := func(attempt string) bool {
		_, _, accepted := e.begin(attempt, func(error) {})
		return accepted
	}
	if accepts("before the engine is ready") {
		t.Fatal("accepted work without an engine")
	}
	e.use(Simulation{}, "digest", 2)
	if !accepts("a") || accepts("a") || !accepts("b") || accepts("c") {
		t.Fatalf("two slots hold %q", e.activeAttempts())
	}
	e.end("a")
	if !accepts("c") {
		t.Fatal("a released slot was not reused")
	}
	e.end("c")
	e.withdraw()
	if accepts("d") {
		t.Fatal("accepted work after the engine stopped")
	}
	e.use(Simulation{}, "digest", 2)
	e.drain()
	if accepts("e") {
		t.Fatal("accepted work while draining")
	}
}

func TestPausedExecutorTakesNothing(t *testing.T) {
	e := newExecutor(newStatusBoard(&tesserav1.WorkerStatus{}), discard())
	e.use(&scriptedRunner{}, "digest", 1)
	e.pause()
	if _, _, accepted := e.begin("while paused", func(error) {}); accepted {
		t.Fatal("a paused computer accepted work")
	}
	e.resume()
	if _, _, accepted := e.begin("after resume", func(error) {}); !accepted {
		t.Fatal("work was refused after the pause")
	}
}
