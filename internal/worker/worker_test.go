package worker

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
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
