package jobs

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/darved2305/Tessera/internal/batch"
)

var start = time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC)

func items(model string, count int) []batch.Item {
	var list []batch.Item
	for i := range count {
		list = append(list, batch.Item{CustomID: fmt.Sprintf("id-%03d", i), Method: "POST", URL: "/v1/chat/completions",
			Body: json.RawMessage(fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"q%d"}]}`, model, i))})
	}
	return list
}

func openStore(t *testing.T, directory string) *Store {
	t.Helper()
	s, err := Open(directory, 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func accept(t *testing.T, s *Store, key string, list []batch.Item, deadline time.Time) string {
	t.Helper()
	id, _, err := s.Accept(t.Context(), start, key, sha256.Sum256([]byte(key)), deadline, list, nil)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func answer(status int) batch.Outcome {
	return batch.Outcome{Response: &batch.Response{StatusCode: status, Body: json.RawMessage(`{}`)}}
}

func TestAcceptedBatchSurvivesReopening(t *testing.T) {
	directory := t.TempDir()
	s := openStore(t, directory)
	id := accept(t, s, "k", items("m", 3), start.Add(time.Hour))
	again, repeated, err := s.Accept(t.Context(), start, "k", sha256.Sum256([]byte("k")), start.Add(time.Hour), items("m", 3), nil)
	if err != nil || !repeated || again != id {
		t.Fatalf("a repeated submission gave %s %v %v", again, repeated, err)
	}
	if _, _, err := s.Accept(t.Context(), start, "k", sha256.Sum256([]byte("other")), start.Add(time.Hour), items("m", 1), nil); !errors.Is(err, ErrKeyReused) {
		t.Fatalf("a reused key gave %v", err)
	}
	taken, err := s.claim(t.Context(), start, nil, preference{})
	if err != nil || taken == nil || taken.item.CustomID != "id-000" {
		t.Fatalf("got %+v, %v", taken, err)
	}
	if _, err := Open(directory, 1<<30); !errors.Is(err, ErrInUse) {
		t.Fatalf("a second coordinator on the same directory got %v", err)
	}
	s.Close()
	reopened := openStore(t, directory)
	if err := reopened.finish(t.Context(), start, taken, answer(200)); !errors.Is(err, errClaimClosed) {
		t.Fatalf("an answer from before the restart was saved: %v", err)
	}
	var claimed []string
	for {
		next, err := reopened.claim(t.Context(), start, nil, preference{})
		if err != nil {
			t.Fatal(err)
		}
		if next == nil {
			break
		}
		claimed = append(claimed, next.item.CustomID)
		if err := reopened.finish(t.Context(), start, next, answer(200)); err != nil {
			t.Fatal(err)
		}
	}
	if fmt.Sprint(claimed) != "[id-000 id-001 id-002]" {
		t.Fatalf("after the restart these were run: %v", claimed)
	}
	b, err := reopened.Get(t.Context(), id)
	if err != nil || b.Done != 3 || b.Failed != 0 || b.Finished.IsZero() {
		t.Fatalf("got %+v, %v", b, err)
	}
	results, err := reopened.Results(t.Context(), id, 1)
	if err != nil || len(results) != 2 {
		t.Fatalf("got %d results after the first, %v", len(results), err)
	}
	var body []byte
	if err := reopened.db.QueryRow("SELECT body FROM items LIMIT 1").Scan(&body); err != nil || body != nil {
		t.Fatalf("a finished request still keeps its prompt: %q %v", body, err)
	}
	info, err := os.Stat(filepath.Join(directory, databaseFile))
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("the database can be read by others: %v %v", info.Mode(), err)
	}
}

func TestOnlyTheCurrentClaimCanFinish(t *testing.T) {
	s := openStore(t, t.TempDir())
	id := accept(t, s, "k", items("m", 1), start.Add(time.Hour))
	first, _ := s.claim(t.Context(), start, nil, preference{})
	if err := s.giveBack(t.Context(), first, start, true, "busy"); err != nil {
		t.Fatal(err)
	}
	second, _ := s.claim(t.Context(), start, nil, preference{})
	if second == nil || second.tries != 2 {
		t.Fatalf("got %+v", second)
	}
	if err := s.finish(t.Context(), start, first, answer(200)); !errors.Is(err, errClaimClosed) {
		t.Fatalf("a stale claim finished: %v", err)
	}
	if err := s.giveBack(t.Context(), first, start, true, ""); !errors.Is(err, errClaimClosed) {
		t.Fatalf("a stale claim gave the request back: %v", err)
	}
	if err := s.finish(t.Context(), start, second, answer(200)); err != nil {
		t.Fatal(err)
	}
	if err := s.finish(t.Context(), start, second, answer(200)); !errors.Is(err, errClaimClosed) {
		t.Fatalf("one claim finished twice: %v", err)
	}
	if b, _ := s.Get(t.Context(), id); b.Done != 1 {
		t.Fatalf("got %+v", b)
	}
}

func TestDeadlineCancelAndModelsThatAreAway(t *testing.T) {
	s := openStore(t, t.TempDir())
	late := accept(t, s, "late", items("away", 2), start.Add(time.Minute))
	stopped := accept(t, s, "stopped", items("here", 2), start.Add(time.Hour))
	next, _ := s.claim(t.Context(), start, []string{"away"}, preference{})
	if next == nil || next.batch != stopped {
		t.Fatalf("a request for a model that is away was taken: %+v", next)
	}
	if err := s.giveBack(t.Context(), next, start.Add(time.Hour), true, "the worker went quiet"); err != nil {
		t.Fatal(err)
	}
	if closed, err := s.closeOverdue(t.Context(), start.Add(2*time.Minute)); err != nil || fmt.Sprint(closed) != fmt.Sprint([]string{late}) {
		t.Fatalf("closed %v, %v", closed, err)
	}
	if err := s.Cancel(t.Context(), start, stopped); err != nil {
		t.Fatal(err)
	}
	if err := s.Cancel(t.Context(), start, stopped); err != nil {
		t.Fatalf("cancelling twice: %v", err)
	}
	if err := s.Cancel(t.Context(), start, "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("got %v", err)
	}
	for _, id := range []string{late, stopped} {
		b, _ := s.Get(t.Context(), id)
		results, _ := s.Results(t.Context(), id, 0)
		if b.Done != 2 || b.Failed != 2 || b.Finished.IsZero() || len(results) != 2 {
			t.Fatalf("%s: %+v with %d results", id, b, len(results))
		}
		var outcome batch.Outcome
		json.Unmarshal(results[0], &outcome)
		if outcome.Error == nil || outcome.CustomID == "" || outcome.Request == "" {
			t.Fatalf("got %s", results[0])
		}
		if id == stopped && outcome.Error.Message != "the batch was cancelled, last problem: the worker went quiet" {
			t.Fatalf("got %q", outcome.Error.Message)
		}
	}
	if b, _ := s.Get(t.Context(), stopped); !b.Cancelled {
		t.Fatal("the batch does not say it was cancelled")
	}
	if next, _ := s.claim(t.Context(), start.Add(2*time.Hour), nil, preference{}); next != nil {
		t.Fatalf("a closed batch still gives out %+v", next)
	}
	if forgotten, err := s.forget(t.Context(), start.Add(3*time.Minute)); err != nil || forgotten != 2 {
		t.Fatalf("forgot %d, %v", forgotten, err)
	}
	if listed, _ := s.List(t.Context()); len(listed) != 0 {
		t.Fatalf("%d batches are kept", len(listed))
	}
}

func TestSizeLimit(t *testing.T) {
	s, err := Open(t.TempDir(), 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, _, err := s.Accept(t.Context(), start, "big", sha256.Sum256(nil), start.Add(time.Hour), items(string(make([]byte, 1000)), 100), nil); !errors.Is(err, ErrFull) {
		t.Fatalf("got %v", err)
	}
	if listed, _ := s.List(t.Context()); len(listed) != 0 {
		t.Fatal("part of a refused batch was saved")
	}
}

func TestNewerFormatIsRefused(t *testing.T) {
	directory := t.TempDir()
	s := openStore(t, directory)
	s.db.Exec("PRAGMA user_version = 99")
	s.Close()
	if _, err := Open(directory, 1<<30); err == nil {
		t.Fatal("a newer format was opened")
	}
}

func TestRunnerAnswersEachRequestOnceAndRetries(t *testing.T) {
	s := openStore(t, t.TempDir())
	var mu sync.Mutex
	calls := map[string]int{}
	var inFlight, most atomic.Int32
	execute := func(ctx context.Context, path string, body []byte) *batch.Response {
		now := inFlight.Add(1)
		defer inFlight.Add(-1)
		for old := most.Load(); now > old && !most.CompareAndSwap(old, now); old = most.Load() {
		}
		mu.Lock()
		calls[string(body)]++
		count := calls[string(body)]
		mu.Unlock()
		time.Sleep(time.Millisecond)
		switch {
		case string(body) == `{"model":"m","messages":[{"role":"user","content":"q3"}]}` && count < 3:
			return batch.NewResponse(http.StatusBadGateway, nil, []byte(`{"error":{"message":"worker lost"}}`))
		case string(body) == `{"model":"m","messages":[{"role":"user","content":"q4"}]}`:
			return batch.NewResponse(http.StatusBadGateway, nil, []byte(`{"error":{"message":"always broken"}}`))
		case string(body) == `{"model":"m","messages":[{"role":"user","content":"q5"}]}`:
			return batch.NewResponse(http.StatusBadRequest, nil, []byte(`{"error":{"message":"bad"}}`))
		}
		return batch.NewResponse(http.StatusOK, http.Header{"Tessera-Worker": {"mac"}}, []byte(`{"ok":true}`))
	}
	runner := NewRunner(s, execute, func() (int, int) { return 3, int(inFlight.Load()) },
		Config{MaxTries: 3, RetryBase: time.Millisecond, RetryMax: 2 * time.Millisecond, Interval: time.Millisecond, KeepFor: time.Hour}, slog.New(slog.DiscardHandler))
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan struct{})
	go func() { defer close(stopped); runner.Run(ctx) }()
	submitted, _, err := runner.Submit(t.Context(), "k", sha256.Sum256(nil), time.Now().Add(time.Hour), items("m", 40))
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		b, _ := runner.Get(t.Context(), submitted.ID)
		if !b.Finished.IsZero() {
			if b.Done != 40 || b.Failed != 2 {
				t.Fatalf("got %+v", b)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("not finished: %+v", b)
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-stopped
	results, _ := runner.Results(t.Context(), submitted.ID, 0)
	if len(results) != 40 {
		t.Fatalf("%d results", len(results))
	}
	seen := map[string]batch.Outcome{}
	for _, line := range results {
		var outcome batch.Outcome
		json.Unmarshal(line, &outcome)
		if _, twice := seen[outcome.CustomID]; twice {
			t.Fatalf("%s has two results", outcome.CustomID)
		}
		seen[outcome.CustomID] = outcome
	}
	if o := seen["id-003"]; !o.Succeeded() || o.Tries != 3 {
		t.Errorf("a request that failed twice: %+v", o)
	}
	if o := seen["id-004"]; o.Error == nil || o.Tries != 3 || o.Error.Message != "always broken" {
		t.Errorf("a request that always fails: %+v %+v", o, o.Error)
	}
	if o := seen["id-005"]; o.Response == nil || o.Response.StatusCode != 400 || o.Tries != 1 {
		t.Errorf("a refused request was retried: %+v", o)
	}
	if most.Load() > 3 {
		t.Errorf("%d requests ran at once on 3 slots", most.Load())
	}
}

func TestRunnerLeavesRoomForOtherWork(t *testing.T) {
	s := openStore(t, t.TempDir())
	var ran atomic.Int32
	runner := NewRunner(s, func(context.Context, string, []byte) *batch.Response {
		ran.Add(1)
		return batch.NewResponse(200, nil, []byte(`{}`))
	}, func() (int, int) { return 2, 2 }, Config{MaxTries: 1, RetryBase: time.Millisecond, RetryMax: time.Millisecond, Interval: time.Millisecond, KeepFor: time.Hour}, slog.New(slog.DiscardHandler))
	runner.Submit(t.Context(), "k", sha256.Sum256(nil), time.Now().Add(time.Hour), items("m", 5))
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	runner.Run(ctx)
	if ran.Load() != 0 {
		t.Fatalf("%d saved requests ran while every slot was busy with other work", ran.Load())
	}
}

func TestStoppingTheCoordinatorUsesNoTry(t *testing.T) {
	s := openStore(t, t.TempDir())
	ctx, cancel := context.WithCancel(t.Context())
	started := make(chan struct{})
	runner := NewRunner(s, func(running context.Context, _ string, _ []byte) *batch.Response {
		close(started)
		<-running.Done()
		return batch.NewResponse(http.StatusGatewayTimeout, nil, []byte(`{}`))
	}, func() (int, int) { return 1, 0 }, Config{MaxTries: 1, RetryBase: time.Millisecond, RetryMax: time.Millisecond, Interval: time.Millisecond, KeepFor: time.Hour}, slog.New(slog.DiscardHandler))
	submitted, _, err := runner.Submit(t.Context(), "k", sha256.Sum256(nil), time.Now().Add(time.Hour), items("m", 1))
	if err != nil {
		t.Fatal(err)
	}
	stopped := make(chan struct{})
	go func() { defer close(stopped); runner.Run(ctx) }()
	<-started
	cancel()
	<-stopped
	b, _ := s.Get(t.Context(), submitted.ID)
	next, _ := s.claim(t.Context(), time.Now(), nil, preference{})
	if b.Done != 0 || next == nil || next.tries != 1 {
		t.Fatalf("a request interrupted by a stop was used up: %+v, %+v", b, next)
	}
}

func TestOpenCreatesAPrivateDirectory(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "new", "state")
	s, err := Open(directory, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if info, err := os.Stat(directory); err != nil || info.Mode().Perm() != 0o700 {
		t.Fatalf("got %v, %v", info, err)
	}
}

func TestStoreOpensInAnyFolder(t *testing.T) {
	base := t.TempDir()
	t.Chdir(base)
	for _, directory := range []string{"state", "with space (1)", "odd#name?x=1", filepath.Join(base, "absolute")} {
		if err := os.MkdirAll(directory, 0o700); err != nil {
			t.Fatal(err)
		}
		s, err := Open(directory, 1<<30)
		if err != nil {
			t.Fatalf("%q: %v", directory, err)
		}
		accept(t, s, directory, items("m", 1), start.Add(time.Hour))
		s.Close()
		absolute := directory
		if !filepath.IsAbs(absolute) {
			absolute = filepath.Join(base, directory)
		}
		if _, err := os.Stat(filepath.Join(absolute, databaseFile)); err != nil {
			t.Fatalf("%q: the database is not inside the folder: %v", directory, err)
		}
		reopened, err := Open(directory, 1<<30)
		if err != nil {
			t.Fatalf("%q reopened: %v", directory, err)
		}
		reopened.Close()
	}
	if entries, _ := os.ReadDir(base); len(entries) != 4 {
		t.Fatalf("files appeared outside the state folders: %v", entries)
	}
}
