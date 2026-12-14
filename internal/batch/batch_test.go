package batch

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func line(id string) string {
	return fmt.Sprintf(`{"custom_id":%q,"method":"POST","url":"/v1/chat/completions","body":{"model":"m","messages":[{"role":"user","content":"hi"}]}}`, id)
}

func items(t *testing.T, count int) []Item {
	t.Helper()
	var text strings.Builder
	for i := range count {
		fmt.Fprintln(&text, line(fmt.Sprintf("q-%03d", i)))
	}
	read, err := Read(strings.NewReader(text.String()))
	if err != nil {
		t.Fatal(err)
	}
	return read
}

func TestReadChecksTheWholeFile(t *testing.T) {
	good := line("a") + "\n\n" + line("b") // blank line, no final newline
	if read, err := Read(strings.NewReader(good)); err != nil || len(read) != 2 {
		t.Fatalf("got %d items, %v", len(read), err)
	}
	for name, input := range map[string]string{
		"empty":           "\n\n",
		"repeated id":     line("a") + "\n" + line("a"),
		"bad id":          strings.Replace(line("a"), `"a"`, `"a b"`, 1),
		"long id":         line(strings.Repeat("i", 256)),
		"wrong method":    strings.Replace(line("a"), "POST", "GET", 1),
		"unknown path":    strings.Replace(line("a"), "/v1/chat/completions", "/v1/embeddings", 1),
		"body not object": strings.Replace(line("a"), `"body":{"model":"m","messages":[{"role":"user","content":"hi"}]}`, `"body":[1]`, 1),
		"streaming":       strings.Replace(line("a"), `"model":"m"`, `"model":"m","stream":true`, 1),
		"unknown field":   strings.Replace(line("a"), `"method"`, `"extra":1,"method"`, 1),
		"not json":        "{",
	} {
		if _, err := Read(strings.NewReader(input)); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
	if read, err := Read(strings.NewReader(strings.Replace(line("a"), `"model":"m"`, `"model":"m","stream":false`, 1))); err != nil || len(read) != 1 {
		t.Fatalf("stream false was refused: %v", err)
	}
}

func TestPreviousSkipsOnlyAnsweredIDs(t *testing.T) {
	results := `{"custom_id":"done","response":{"status_code":200,"body":{}},"tries":1}
{"custom_id":"failed","error":{"code":"503","message":"x"},"tries":3}
{"custom_id":"later","response":{"status_code":503,"body":{}},"tries":1}
{"custom_id":"later","response":{"status_code":200,"body":{}},"tries":1}
{"custom_id":"cut","resp`
	done, err := Previous(strings.NewReader(results))
	if err != nil || !done["done"] || done["failed"] || !done["later"] || len(done) != 3 {
		t.Fatalf("got %v, %v", done, err)
	}
}

// flaky fails each ID's first tries in turn with every kind of recoverable
// failure, and remembers the keys it saw.
type flaky struct {
	mu       sync.Mutex
	tries    map[string]int
	keys     map[string]bool
	inFlight atomic.Int32
	peak     atomic.Int32
	capacity int32
	full     atomic.Int32
}

func (f *flaky) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	now := f.inFlight.Add(1)
	defer f.inFlight.Add(-1)
	for peak := f.peak.Load(); now > peak && !f.peak.CompareAndSwap(peak, now); peak = f.peak.Load() {
	}
	if f.capacity > 0 && now > f.capacity {
		f.full.Add(1)
		w.Header().Set("Retry-After", "0")
		http.Error(w, `{"error":{"message":"queue is full"}}`, http.StatusTooManyRequests)
		return
	}
	key := r.Header.Get("Idempotency-Key")
	io.Copy(io.Discard, r.Body)
	f.mu.Lock()
	f.tries[key]++
	try := f.tries[key]
	f.keys[key] = true
	f.mu.Unlock()
	time.Sleep(5 * time.Millisecond)
	switch {
	case strings.HasSuffix(key, "1") && try == 1:
		http.Error(w, `{"error":{"message":"no worker"}}`, http.StatusServiceUnavailable)
	case strings.HasSuffix(key, "2") && try == 1:
		http.Error(w, `{"error":{"message":"worker lost"}}`, http.StatusBadGateway)
	case strings.HasSuffix(key, "3") && try < 3:
		hijacked, _, _ := w.(http.Hijacker).Hijack()
		hijacked.Close()
	case strings.HasSuffix(key, "4"):
		http.Error(w, `{"error":{"message":"bad request"}}`, http.StatusBadRequest)
	default:
		w.Header().Set("Tessera-Worker", "mac")
		w.Header().Set("Tessera-Queued-Ms", "12")
		fmt.Fprintf(w, `{"id":%q}`, key)
	}
}

func run(t *testing.T, server http.Handler, cfg Config, work []Item) map[string][]Outcome {
	t.Helper()
	listening := httptest.NewServer(server)
	t.Cleanup(listening.Close)
	cfg.API, cfg.Key, cfg.Client = listening.URL, "key", listening.Client()
	if cfg.RetryBase == 0 {
		cfg.RetryBase, cfg.RetryMax = time.Millisecond, 20*time.Millisecond
	}
	var mu sync.Mutex
	got := map[string][]Outcome{}
	if err := Run(t.Context(), cfg, work, func(outcome Outcome) error {
		mu.Lock()
		defer mu.Unlock()
		got[outcome.CustomID] = append(got[outcome.CustomID], outcome)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return got
}

func TestEveryRequestGetsOneOutcomeThroughFailures(t *testing.T) {
	server := &flaky{tries: map[string]int{}, keys: map[string]bool{}}
	work := items(t, 100)
	got := run(t, server, Config{}, work)
	if len(got) != 100 {
		t.Fatalf("%d of 100 requests have an outcome", len(got))
	}
	for _, item := range work {
		outcomes := got[item.CustomID]
		if len(outcomes) != 1 {
			t.Fatalf("%s has %d outcomes", item.CustomID, len(outcomes))
		}
		outcome := outcomes[0]
		last := item.CustomID[len(item.CustomID)-1]
		wantTries := map[byte]int{'1': 2, '2': 2, '4': 1}[last]
		if wantTries == 0 {
			wantTries = 1
		}
		// Go's client resends a keyed request once itself when the
		// connection drops, so a dropped request takes one to three of the
		// batch's own tries; the server must see all three.
		if last == '3' {
			server.mu.Lock()
			seen := server.tries[item.CustomID]
			server.mu.Unlock()
			if outcome.Tries < 1 || outcome.Tries > 3 || seen != 3 {
				t.Errorf("%s took %d tries and reached the server %d times", item.CustomID, outcome.Tries, seen)
			}
		} else if outcome.Tries != wantTries {
			t.Errorf("%s took %d tries, want %d", item.CustomID, outcome.Tries, wantTries)
		}
		if strings.HasSuffix(item.CustomID, "4") {
			if outcome.Succeeded() || outcome.Response.StatusCode != 400 {
				t.Errorf("%s: a refused request was not reported as refused: %+v", item.CustomID, outcome)
			}
			continue
		}
		if !outcome.Succeeded() || outcome.Response.Worker != "mac" || outcome.Response.QueuedMS != 12 ||
			string(outcome.Response.Body) != fmt.Sprintf(`{"id":%q}`, item.CustomID) {
			t.Errorf("%s: %+v", item.CustomID, outcome.Response)
		}
	}
	if len(server.keys) != 100 {
		t.Fatalf("the server saw %d keys for 100 requests", len(server.keys))
	}
}

func TestBatchFollowsWhatTheCoordinatorAccepts(t *testing.T) {
	server := &flaky{tries: map[string]int{}, keys: map[string]bool{}, capacity: 8}
	work := items(t, 200)
	got := run(t, server, Config{}, work)
	answered := 0
	for _, outcomes := range got {
		if len(outcomes) == 1 && (outcomes[0].Succeeded() || outcomes[0].Response.StatusCode == 400) {
			answered++
		}
	}
	if answered != 200 {
		t.Fatalf("%d of 200 requests were answered", answered)
	}
	if full := server.full.Load(); full > 20 {
		t.Fatalf("the batch was told the queue was full %d times for 200 requests", full)
	}
	t.Logf("queue full %d times, at most %d in flight", server.full.Load(), server.peak.Load())
}

func TestFixedConcurrencyIsRespected(t *testing.T) {
	server := &flaky{tries: map[string]int{}, keys: map[string]bool{}}
	run(t, server, Config{Concurrency: 3}, items(t, 40))
	if peak := server.peak.Load(); peak > 3 {
		t.Fatalf("%d requests were in flight with a limit of 3", peak)
	}
}

func TestDeadlineEndsAClusterThatNeverRecovers(t *testing.T) {
	down := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, `{"error":{"message":"no connected worker serves this model"}}`, http.StatusServiceUnavailable)
	})
	started := time.Now()
	got := run(t, down, Config{Deadline: time.Now().Add(300 * time.Millisecond)}, items(t, 20))
	if took := time.Since(started); took > 5*time.Second {
		t.Fatalf("the batch ran %v past a 300 ms deadline", took)
	}
	for id, outcomes := range got {
		if len(outcomes) != 1 || outcomes[0].Succeeded() || outcomes[0].Error == nil ||
			!strings.Contains(outcomes[0].Error.Message, "no connected worker") {
			t.Fatalf("%s: %+v", id, outcomes)
		}
	}
	if len(got) != 20 {
		t.Fatalf("%d of 20 requests have an outcome", len(got))
	}
}

func TestRecordingFailureStopsTheBatch(t *testing.T) {
	server := &flaky{tries: map[string]int{}, keys: map[string]bool{}}
	listening := httptest.NewServer(server)
	defer listening.Close()
	calls := 0
	err := Run(context.Background(), Config{API: listening.URL, Client: listening.Client(), RetryBase: time.Millisecond, RetryMax: time.Millisecond, Concurrency: 1},
		items(t, 30), func(Outcome) error {
			calls++
			return fmt.Errorf("disk full")
		})
	if err == nil || !strings.Contains(err.Error(), "disk full") {
		t.Fatalf("got %v", err)
	}
}

func TestDeadlineKeepsTheRealReason(t *testing.T) {
	var tries atomic.Int32
	release := make(chan struct{})
	stuck := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if tries.Add(1) == 1 {
			http.Error(w, `{"error":{"message":"no connected worker serves this model"}}`, http.StatusServiceUnavailable)
			return
		}
		select {
		case <-r.Context().Done():
		case <-release:
		}
	})
	got := run(t, stuck, Config{Deadline: time.Now().Add(300 * time.Millisecond)}, items(t, 1))
	// Cleanups run last first, so this frees the handler before the server
	// closes.
	t.Cleanup(func() { close(release) })
	outcome := got["q-000"][0]
	if outcome.Error == nil || !strings.Contains(outcome.Error.Message, "no connected worker") || outcome.Tries != 2 {
		t.Fatalf("the deadline hid why the request failed: %+v", outcome.Error)
	}
}
