package api

import (
	"context"
	"crypto/sha256"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
	"github.com/darved2305/Tessera/internal/coordinator"
)

func startKeeping(t *testing.T, generate fakeGenerator, limit int) *httptest.Server {
	t.Helper()
	a := New(Config{RequestTimeout: time.Minute, WriteTimeout: time.Second, MaxOutputTokens: 100, MaxMessages: 10, ResultBytes: limit, ResultAge: time.Hour},
		generate, func(header string) bool { return header == "Bearer key" }, slog.New(slog.DiscardHandler))
	server := httptest.NewServer(a.Handler())
	t.Cleanup(server.Close)
	return server
}

// counting answers with a different text each time, so a replay is visible.
func counting(calls *atomic.Int32) fakeGenerator {
	return func(_ context.Context, request coordinator.Request, _ coordinator.Emit) (coordinator.Answer, error) {
		n := calls.Add(1)
		return coordinator.Answer{Worker: "mac", Attempts: 1, Text: strings.Repeat("x", int(n)),
			Finished: &tesserav1.Finished{FinishReason: "stop"}}, nil
	}
}

func TestSameKeyIsAnsweredOnce(t *testing.T) {
	var calls atomic.Int32
	server := startKeeping(t, counting(&calls), 1<<20)
	first, firstBody := post(t, server, question+`}`, idempotencyHeader, "item-1")
	again, againBody := post(t, server, question+`}`, idempotencyHeader, "item-1")
	if calls.Load() != 1 || first.StatusCode != 200 || again.StatusCode != 200 || firstBody != againBody {
		t.Fatalf("%d runs, answers %q and %q", calls.Load(), firstBody, againBody)
	}
	if first.Header.Get(replayedHeader) != "" || again.Header.Get(replayedHeader) != "true" || again.Header.Get("Tessera-Worker") != "mac" {
		t.Fatalf("headers %v then %v", first.Header, again.Header)
	}
	if _, other := post(t, server, question+`}`, idempotencyHeader, "item-2"); calls.Load() != 2 || other == firstBody {
		t.Fatal("a different key reused an answer")
	}
	post(t, server, question+`}`)
	post(t, server, question+`}`)
	if calls.Load() != 4 {
		t.Fatal("requests without a key were deduplicated")
	}
}

func TestConcurrentDuplicatesRunOnce(t *testing.T) {
	var calls atomic.Int32
	release := make(chan struct{})
	server := startKeeping(t, func(ctx context.Context, request coordinator.Request, emit coordinator.Emit) (coordinator.Answer, error) {
		<-release
		return counting(&calls)(ctx, request, emit)
	}, 1<<20)
	var wg sync.WaitGroup
	bodies := make([]string, 20)
	for i := range bodies {
		wg.Go(func() { _, bodies[i] = post(t, server, question+`}`, idempotencyHeader, "burst") })
	}
	time.Sleep(100 * time.Millisecond)
	close(release)
	wg.Wait()
	for _, body := range bodies {
		if body != bodies[0] || !strings.Contains(body, `"content":"x"`) {
			t.Fatalf("duplicates got different answers: %q and %q", bodies[0], body)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("20 duplicates ran %d times", calls.Load())
	}
}

func TestFailureIsNotKept(t *testing.T) {
	var calls atomic.Int32
	server := startKeeping(t, func(ctx context.Context, request coordinator.Request, emit coordinator.Emit) (coordinator.Answer, error) {
		if calls.Add(1) == 1 {
			return coordinator.Answer{}, coordinator.ErrQueueTimeout
		}
		return coordinator.Answer{Worker: "mac", Attempts: 1, Text: "ok", Finished: &tesserav1.Finished{}}, nil
	}, 1<<20)
	if failed, _ := post(t, server, question+`}`, idempotencyHeader, "k"); failed.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("got %d", failed.StatusCode)
	}
	if retried, body := post(t, server, question+`}`, idempotencyHeader, "k"); retried.StatusCode != 200 || !strings.Contains(body, `"ok"`) || calls.Load() != 2 {
		t.Fatalf("a retry after a failure got %d %s after %d runs", retried.StatusCode, body, calls.Load())
	}
}

func TestWaiterTakesOverWhenTheFirstClientLeaves(t *testing.T) {
	var calls atomic.Int32
	started := make(chan struct{}, 2)
	server := startKeeping(t, func(ctx context.Context, request coordinator.Request, emit coordinator.Emit) (coordinator.Answer, error) {
		if calls.Add(1) == 1 {
			started <- struct{}{}
			<-ctx.Done()
			return coordinator.Answer{}, ctx.Err()
		}
		return coordinator.Answer{Worker: "mac", Attempts: 1, Text: "second", Finished: &tesserav1.Finished{}}, nil
	}, 1<<20)
	ctx, leave := context.WithCancel(t.Context())
	go func() {
		request, _ := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/v1/chat/completions", strings.NewReader(question+`}`))
		request.Header.Set("Authorization", "Bearer key")
		request.Header.Set(idempotencyHeader, "k")
		if response, err := http.DefaultClient.Do(request); err == nil {
			response.Body.Close()
		}
	}()
	<-started
	waiting := make(chan string, 1)
	go func() {
		response, body := post(t, server, question+`}`, idempotencyHeader, "k")
		waiting <- response.Status + " " + body
	}()
	time.Sleep(50 * time.Millisecond)
	leave()
	select {
	case got := <-waiting:
		if !strings.HasPrefix(got, "200") || !strings.Contains(got, "second") {
			t.Fatalf("the waiting duplicate got %s", got)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the waiting duplicate never got an answer")
	}
}

func TestKeyRulesAreEnforced(t *testing.T) {
	var calls atomic.Int32
	server := startKeeping(t, counting(&calls), 1<<20)
	post(t, server, question+`}`, idempotencyHeader, "k")
	if changed, body := post(t, server, question+`,"temperature":0}`, idempotencyHeader, "k"); changed.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("a key reused for another request got %d %s", changed.StatusCode, body)
	}
	for name, key := range map[string]string{"space": "a b", "too long": strings.Repeat("k", maxKeyBytes+1), "control": "a\tb", "unicode": "ключ"} {
		if bad, _ := post(t, server, question+`}`, idempotencyHeader, key); bad.StatusCode != http.StatusBadRequest {
			t.Errorf("%s key got %d", name, bad.StatusCode)
		}
	}
	if streamed, _ := post(t, server, question+`,"stream":true}`, idempotencyHeader, "s"); streamed.StatusCode != http.StatusBadRequest {
		t.Fatalf("a streamed request with a key got %d", streamed.StatusCode)
	}
	if calls.Load() != 1 {
		t.Fatalf("refused requests ran: %d", calls.Load())
	}
}

func TestKeptResultsAreBounded(t *testing.T) {
	now := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)
	store := newResults(300, time.Hour)
	store.now = func() time.Time { return now }
	keep := func(key string, size int) {
		entry, owner, _ := store.claim(key, sha256.Sum256([]byte(key)))
		if !owner {
			t.Fatalf("%s was already kept", key)
		}
		store.settle(entry, 200, http.Header{"Content-Type": {"application/json"}}, []byte(strings.Repeat("b", size)))
	}
	kept := func(key string) bool {
		store.mu.Lock()
		defer store.mu.Unlock()
		return store.byKey[key] != nil
	}
	keep("a", 100)
	keep("b", 100)
	keep("c", 100)
	if kept("a") || !kept("b") || !kept("c") || store.used > store.limit {
		t.Fatalf("memory bound not kept: used %d of %d", store.used, store.limit)
	}
	keep("huge", 1000)
	if kept("huge") || !kept("c") {
		t.Fatal("an answer larger than the whole store was kept or evicted others")
	}
	now = now.Add(2 * time.Hour)
	store.claim("probe", sha256.Sum256([]byte("probe")))
	if kept("b") || kept("c") || store.used != 0 {
		t.Fatalf("old answers outlived their age: used %d", store.used)
	}
	if _, _, conflict := store.claim("probe", sha256.Sum256([]byte("other"))); !conflict {
		t.Fatal("a running key accepted a different request")
	}
}

func TestKeyBelongsToOneEndpoint(t *testing.T) {
	var calls atomic.Int32
	server := startKeeping(t, counting(&calls), 1<<20)
	post(t, server, question+`}`, idempotencyHeader, "k")
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+"/v1/messages/count_tokens", strings.NewReader(question+`}`))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer key")
	request.Header.Set(idempotencyHeader, "k")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusUnprocessableEntity || response.Header.Get(replayedHeader) != "" {
		t.Fatalf("a key from one endpoint was replayed on another: %d", response.StatusCode)
	}
}

func TestRecorderNeverFlushesEarly(t *testing.T) {
	client := httptest.NewRecorder()
	recorded := &recorder{ResponseWriter: client, header: make(http.Header), status: http.StatusOK}
	recorded.Header().Set("Content-Type", "text/plain")
	recorded.Write([]byte("partial"))
	if err := http.NewResponseController(recorded).Flush(); err != nil {
		t.Fatal(err)
	}
	if client.Flushed || client.Body.Len() != 0 {
		t.Fatal("part of an answer reached the client before it was complete")
	}
}
