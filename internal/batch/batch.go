// Package batch sends a file of requests through the Tessera API, each under
// its own ID, retries what can recover, and accounts for every ID.
package batch

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Paths a batch may call. They match the coordinator's API.
var Paths = []string{"/v1/chat/completions", "/v1/messages", "/v1/messages/count_tokens"}

// Item is one line of the input, in the OpenAI batch format.
type Item struct {
	CustomID string          `json:"custom_id"`
	Method   string          `json:"method"`
	URL      string          `json:"url"`
	Body     json.RawMessage `json:"body"`
}

// Fingerprint identifies exactly what is asked, so an answer is never taken
// for the answer to a different request under the same ID.
func (item Item) Fingerprint() string {
	sum := sha256.Sum256([]byte(item.URL + "\n" + string(item.Body)))
	return hex.EncodeToString(sum[:])
}

func (item Item) model() string {
	var body struct {
		Model string `json:"model"`
	}
	json.Unmarshal(item.Body, &body)
	return body.Model
}

// Outcome is one line of the output. Every ID gets exactly one per run.
type Outcome struct {
	CustomID string `json:"custom_id"`
	// Run names the batch and Request is the request's fingerprint.
	Run        string    `json:"run"`
	Request    string    `json:"request_sha256"`
	Response   *Response `json:"response,omitempty"`
	Error      *Failure  `json:"error,omitempty"`
	Tries      int       `json:"tries"`
	DurationMS int64     `json:"duration_ms"`
}

type Response struct {
	StatusCode  int             `json:"status_code"`
	Body        json.RawMessage `json:"body"`
	Worker      string          `json:"worker,omitempty"`
	ModelSHA256 string          `json:"model_sha256,omitempty"`
	Attempts    int             `json:"attempts,omitempty"`
	QueuedMS    int64           `json:"queued_ms"`
	PredictedMS int64           `json:"predicted_ms"`
	Replayed    bool            `json:"replayed,omitempty"`
}

type Failure struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// Succeeded reports whether the outcome is a final answer.
func (o Outcome) Succeeded() bool {
	return o.Response != nil && o.Response.StatusCode >= 200 && o.Response.StatusCode < 300
}

// Read parses and checks the whole input before anything is sent, so a bad
// line never leaves a batch half run.
func Read(input io.Reader) ([]Item, error) {
	var items []Item
	seen := make(map[string]int)
	lines := bufio.NewReader(input)
	for number := 1; ; number++ {
		line, err := lines.ReadBytes('\n')
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, fmt.Errorf("read batch: %w", err)
		}
		last := err != nil
		line = bytes.TrimSpace(line)
		if len(line) == 0 {
			if last {
				break
			}
			continue
		}
		var item Item
		decoder := json.NewDecoder(bytes.NewReader(line))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&item); err != nil {
			return nil, fmt.Errorf("line %d: %v", number, err)
		}
		if err := item.check(); err != nil {
			return nil, fmt.Errorf("line %d: %v", number, err)
		}
		if first, repeated := seen[item.CustomID]; repeated {
			return nil, fmt.Errorf("line %d: custom_id %q is already used on line %d", number, item.CustomID, first)
		}
		seen[item.CustomID] = number
		items = append(items, item)
		if last {
			break
		}
	}
	if len(items) == 0 {
		return nil, errors.New("the batch has no requests")
	}
	return items, nil
}

func (item Item) check() error {
	if item.CustomID == "" || len(item.CustomID) > 255 || strings.ContainsFunc(item.CustomID, func(r rune) bool { return r < 0x21 || r > 0x7e }) {
		return errors.New("custom_id must be 1 to 255 visible ASCII characters")
	}
	if item.Method != http.MethodPost {
		return fmt.Errorf("method must be POST, not %q", item.Method)
	}
	if !slices.Contains(Paths, item.URL) {
		return fmt.Errorf("url must be one of %s", strings.Join(Paths, ", "))
	}
	var body map[string]json.RawMessage
	if err := json.Unmarshal(item.Body, &body); err != nil {
		return errors.New("body must be a JSON object")
	}
	if stream := body["stream"]; stream != nil && string(bytes.TrimSpace(stream)) != "false" {
		return errors.New("a batch request cannot stream")
	}
	return nil
}

type Config struct {
	API string
	Key string
	// Run keeps this batch's requests apart from another batch that happens
	// to use the same IDs.
	Run    string
	Client *http.Client
	// Deadline is when unanswered items give up. Zero means never.
	Deadline time.Time
	// RetryBase and RetryMax shape the wait between tries when the server
	// does not say how long to wait.
	RetryBase time.Duration
	RetryMax  time.Duration
	// Concurrency caps requests in flight. Zero learns the cap from the
	// coordinator: when it answers that its queue is full, fewer are sent.
	Concurrency int
}

// Run sends every item and calls record once per item with
// its final outcome. Items still unanswered at the deadline fail.
func Run(ctx context.Context, cfg Config, items []Item, record func(Outcome) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if !cfg.Deadline.IsZero() {
		ctx, cancel = context.WithDeadline(ctx, cfg.Deadline)
		defer cancel()
	}
	limit := newWindow(cfg.Concurrency, len(items))
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		firstErr error
	)
	for _, item := range items {
		if err := limit.acquire(ctx); err != nil {
			outcome := Outcome{CustomID: item.CustomID, Run: cfg.Run, Request: item.Fingerprint(), Error: &Failure{Code: "deadline", Message: "the batch deadline passed before it was sent"}}
			mu.Lock()
			if err := record(outcome); err != nil && firstErr == nil {
				firstErr = err
			}
			mu.Unlock()
			continue
		}
		wg.Go(func() {
			outcome := send(ctx, cfg, item, limit)
			mu.Lock()
			defer mu.Unlock()
			if err := record(outcome); err != nil && firstErr == nil {
				firstErr = err
				cancel()
			}
		})
	}
	wg.Wait()
	return firstErr
}

// send tries an item until it has a final answer or the deadline passes. It
// holds a place in the window only while a try is in flight, so a request
// waiting to retry leaves room for the others. Tries counts the batch's own
// tries: Go's HTTP client may also resend a request carrying an
// Idempotency-Key once when its connection drops before any answer.
func send(ctx context.Context, cfg Config, item Item, limit *window) Outcome {
	started := time.Now()
	outcome := Outcome{CustomID: item.CustomID, Run: cfg.Run, Request: item.Fingerprint()}
	for {
		if outcome.Tries > 0 {
			if err := limit.acquire(ctx); err != nil {
				outcome.Error.Message = fmt.Sprintf("the batch deadline passed after %d tries, last: %s", outcome.Tries, outcome.Error.Message)
				return outcome
			}
		}
		outcome.Tries++
		response, wait, err := try(ctx, cfg, item)
		outcome.DurationMS = time.Since(started).Milliseconds()
		full := response != nil && response.StatusCode == http.StatusTooManyRequests
		if full {
			limit.shrink()
		}
		limit.release()
		if err == nil && !retryable(response.StatusCode) {
			outcome.Response, outcome.Error = response, nil
			limit.grow()
			return outcome
		}
		failure := &Failure{Code: "unavailable"}
		if err != nil {
			failure.Message = err.Error()
		} else {
			failure.Code, failure.Message = strconv.Itoa(response.StatusCode), summary(response.Body)
		}
		// A try cut short by the deadline says nothing new; keep the last
		// real reason.
		if err != nil && ctx.Err() != nil && outcome.Error != nil {
			failure = outcome.Error
		}
		outcome.Error = failure
		if wait <= 0 {
			wait = backoff(cfg.RetryBase, cfg.RetryMax, outcome.Tries)
		}
		select {
		case <-ctx.Done():
			failure.Message = fmt.Sprintf("the batch deadline passed after %d tries, last: %s", outcome.Tries, failure.Message)
			return outcome
		case <-time.After(wait):
		}
	}
}

// key lets the coordinator recognize a request it has already answered. It
// covers the request itself, so one corrected after a failure is a new one.
func (cfg Config) key(item Item) string {
	sum := sha256.Sum256([]byte(cfg.Run + "\n" + item.CustomID + "\n" + item.Fingerprint()))
	return hex.EncodeToString(sum[:])
}

func try(ctx context.Context, cfg Config, item Item) (*Response, time.Duration, error) {
	request, err := http.NewRequestWithContext(ctx, item.Method, strings.TrimSuffix(cfg.API, "/")+item.URL, bytes.NewReader(item.Body))
	if err != nil {
		return nil, 0, err
	}
	request.Header.Set("Authorization", "Bearer "+cfg.Key)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", cfg.key(item))
	answer, err := cfg.Client.Do(request)
	if err != nil {
		return nil, 0, err
	}
	defer answer.Body.Close()
	body, err := io.ReadAll(answer.Body)
	if err != nil {
		return nil, 0, err
	}
	if !json.Valid(body) {
		body, _ = json.Marshal(string(body))
	}
	number := func(name string) int64 {
		value, _ := strconv.ParseInt(answer.Header.Get(name), 10, 64)
		return value
	}
	response := &Response{
		StatusCode:  answer.StatusCode,
		Body:        body,
		Worker:      answer.Header.Get("Tessera-Worker"),
		ModelSHA256: answer.Header.Get("Tessera-Model-Sha256"),
		Attempts:    int(number("Tessera-Attempts")),
		QueuedMS:    number("Tessera-Queued-Ms"),
		PredictedMS: number("Tessera-Predicted-Ms"),
		Replayed:    answer.Header.Get("Idempotent-Replayed") == "true",
	}
	wait := time.Duration(number("Retry-After")) * time.Second
	return response, wait, nil
}

// retryable is true for answers that a later try can change: an overloaded
// or unavailable cluster, a lost worker or a request that ran out of time.
func retryable(status int) bool {
	switch status {
	case http.StatusTooManyRequests, http.StatusInternalServerError, http.StatusBadGateway,
		http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	}
	return false
}

func backoff(base, most time.Duration, tries int) time.Duration {
	ceiling := min(base<<min(tries-1, 30), most)
	return time.Duration(rand.Int64N(int64(ceiling)) + 1)
}

func summary(body json.RawMessage) string {
	var parsed struct {
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if json.Unmarshal(body, &parsed) == nil && parsed.Error.Message != "" {
		return parsed.Error.Message
	}
	return string(body)
}

// window bounds requests in flight the way TCP bounds data in flight. With no
// fixed cap it starts with one request and adds one per answer, doubling each
// round, until the coordinator first says its queue is full. Then it halves,
// and from there grows by one per full window of answers, so it settles just
// under what the coordinator accepts and a passing rush does not slow the
// rest of the batch for good.
type window struct {
	mu        sync.Mutex
	changed   chan struct{}
	cap       int
	most      int
	adaptive  bool
	slowStart bool
	answered  int
	inFlight  int
}

func newWindow(fixed, total int) *window {
	if fixed > 0 {
		return &window{cap: fixed, most: fixed, changed: make(chan struct{})}
	}
	return &window{cap: 1, most: total, adaptive: true, slowStart: true, changed: make(chan struct{})}
}

func (w *window) acquire(ctx context.Context) error {
	for {
		w.mu.Lock()
		if w.inFlight < w.cap {
			w.inFlight++
			w.mu.Unlock()
			return nil
		}
		changed := w.changed
		w.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (w *window) release() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.inFlight--
	close(w.changed)
	w.changed = make(chan struct{})
}

// shrink halves what was in flight when the queue filled.
func (w *window) shrink() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.adaptive {
		w.cap = max(min(w.cap, w.inFlight/2), 1)
		w.answered = 0
		w.slowStart = false
	}
}

// grow raises the cap by one once a full window of requests was answered.
func (w *window) grow() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.adaptive || w.cap >= w.most {
		return
	}
	if w.answered++; w.slowStart || w.answered >= w.cap {
		w.cap++
		w.answered = 0
		close(w.changed)
		w.changed = make(chan struct{})
	}
}
