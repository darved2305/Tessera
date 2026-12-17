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

const (
	PriorityHeader = "Tessera-Priority"
	Background     = "background"
)

var Paths = []string{"/v1/chat/completions", "/v1/messages", "/v1/messages/count_tokens"}

type Item struct {
	CustomID string          `json:"custom_id"`
	Method   string          `json:"method"`
	URL      string          `json:"url"`
	Body     json.RawMessage `json:"body"`
}

func (item Item) Fingerprint() string {
	sum := sha256.Sum256([]byte(item.URL + "\n" + string(item.Body)))
	return hex.EncodeToString(sum[:])
}

func (item Item) Model() string {
	var body struct {
		Model string `json:"model"`
	}
	json.Unmarshal(item.Body, &body)
	return body.Model
}

type Outcome struct {
	CustomID   string    `json:"custom_id"`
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

func (o Outcome) Succeeded() bool {
	return o.Response != nil && o.Response.StatusCode >= 200 && o.Response.StatusCode < 300
}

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
	API         string
	Key         string
	Run         string
	Client      *http.Client
	Deadline    time.Time
	RetryBase   time.Duration
	RetryMax    time.Duration
	Concurrency int
	MinShared   int
	QueueLimit  time.Duration
}

func Run(ctx context.Context, cfg Config, items []Item, record func(Outcome) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if !cfg.Deadline.IsZero() {
		ctx, cancel = context.WithDeadline(ctx, cfg.Deadline)
		defer cancel()
	}
	limit := newWindow(cfg.Concurrency, len(items))
	queue := newSendOrder(items, cfg.MinShared)
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		firstErr error
	)
	save := func(outcome Outcome) {
		mu.Lock()
		defer mu.Unlock()
		if err := record(outcome); err != nil && firstErr == nil {
			firstErr = err
			cancel()
		}
	}
	for {
		if err := limit.acquire(ctx); err != nil {
			for _, item := range queue.rest() {
				save(Outcome{CustomID: item.CustomID, Run: cfg.Run, Request: item.Fingerprint(), Error: &Failure{Code: "deadline", Message: "the batch deadline passed before it was sent"}})
			}
			break
		}
		item, found := queue.next()
		if !found {
			limit.release()
			break
		}
		wg.Go(func() { save(send(ctx, cfg, item, limit, func() { queue.done(item) })) })
	}
	wg.Wait()
	return firstErr
}

func send(ctx context.Context, cfg Config, item Item, limit *window, answered func()) Outcome {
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
		final := err == nil && !Retryable(response.StatusCode)
		if final {
			answered()
		}
		limit.release()
		if final {
			outcome.Response, outcome.Error = response, nil
			if cfg.QueueLimit > 0 && time.Duration(response.QueuedMS)*time.Millisecond > cfg.QueueLimit {
				limit.ease()
			} else {
				limit.grow()
			}
			return outcome
		}
		failure := &Failure{Code: "unavailable"}
		if err != nil {
			failure.Message = err.Error()
		} else {
			failure.Code, failure.Message = strconv.Itoa(response.StatusCode), response.Problem()
		}
		if err != nil && ctx.Err() != nil && outcome.Error != nil {
			failure = outcome.Error
		}
		outcome.Error = failure
		if wait <= 0 {
			wait = Backoff(cfg.RetryBase, cfg.RetryMax, outcome.Tries)
		}
		select {
		case <-ctx.Done():
			failure.Message = fmt.Sprintf("the batch deadline passed after %d tries, last: %s", outcome.Tries, failure.Message)
			return outcome
		case <-time.After(wait):
		}
	}
}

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
	request.Header.Set(PriorityHeader, Background)
	answer, err := cfg.Client.Do(request)
	if err != nil {
		return nil, 0, err
	}
	defer answer.Body.Close()
	body, err := io.ReadAll(answer.Body)
	if err != nil {
		return nil, 0, err
	}
	seconds, _ := strconv.Atoi(answer.Header.Get("Retry-After"))
	return NewResponse(answer.StatusCode, answer.Header, body), time.Duration(seconds) * time.Second, nil
}

func NewResponse(status int, header http.Header, body []byte) *Response {
	if !json.Valid(body) {
		body, _ = json.Marshal(string(body))
	}
	number := func(name string) int64 {
		value, _ := strconv.ParseInt(header.Get(name), 10, 64)
		return value
	}
	return &Response{
		StatusCode:  status,
		Body:        body,
		Worker:      header.Get("Tessera-Worker"),
		ModelSHA256: header.Get("Tessera-Model-Sha256"),
		Attempts:    int(number("Tessera-Attempts")),
		QueuedMS:    number("Tessera-Queued-Ms"),
		PredictedMS: number("Tessera-Predicted-Ms"),
		Replayed:    header.Get("Idempotent-Replayed") == "true",
	}
}

func Retryable(status int) bool {
	switch status {
	case http.StatusTooManyRequests, http.StatusInternalServerError, http.StatusBadGateway,
		http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	}
	return false
}

func Backoff(base, most time.Duration, tries int) time.Duration {
	ceiling := min(base<<min(tries-1, 30), most)
	return time.Duration(rand.Int64N(int64(ceiling)) + 1)
}

func (r Response) Problem() string {
	var parsed struct {
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if json.Unmarshal(r.Body, &parsed) == nil && parsed.Error.Message != "" {
		return parsed.Error.Message
	}
	return string(r.Body)
}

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

func (w *window) shrink() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.adaptive {
		w.cap = max(min(w.cap, w.inFlight/2), 1)
		w.answered = 0
		w.slowStart = false
	}
}

func (w *window) ease() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.adaptive {
		w.cap = max(w.cap-1, 1)
		w.answered = 0
		w.slowStart = false
	}
}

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
