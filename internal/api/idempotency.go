package api

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

const (
	idempotencyHeader = "Idempotency-Key"
	replayedHeader    = "Idempotent-Replayed"
	maxKeyBytes       = 255
)

type results struct {
	mu       sync.Mutex
	limit    int
	maxAge   time.Duration
	used     int
	byKey    map[string]*result
	finished []*result
	now      func() time.Time
}

type result struct {
	key         string
	fingerprint [sha256.Size]byte
	done        chan struct{}
	kept        bool
	at          time.Time

	status int
	header http.Header
	body   []byte
}

func (r *result) size() int {
	total := len(r.key) + len(r.body)
	for name, values := range r.header {
		for _, value := range values {
			total += len(name) + len(value)
		}
	}
	return total
}

func newResults(limitBytes int, maxAge time.Duration) *results {
	return &results{limit: limitBytes, maxAge: maxAge, byKey: make(map[string]*result), now: time.Now}
}

func (s *results) claim(key string, fingerprint [sha256.Size]byte) (current *result, owner, conflict bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expire()
	if existing := s.byKey[key]; existing != nil {
		if existing.fingerprint != fingerprint {
			return nil, false, true
		}
		return existing, false, false
	}
	current = &result{key: key, fingerprint: fingerprint, done: make(chan struct{})}
	s.byKey[key] = current
	return current, true, false
}

func (s *results) settle(current *result, status int, header http.Header, body []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	current.status, current.header, current.body = status, header, body
	current.at = s.now()
	successful := status >= 200 && status < 300
	if successful && current.size() <= s.limit {
		current.kept = true
		s.used += current.size()
		s.finished = append(s.finished, current)
		for s.used > s.limit {
			s.evict()
		}
	} else if s.byKey[current.key] == current {
		delete(s.byKey, current.key)
	}
	close(current.done)
}

func (s *results) expire() {
	for len(s.finished) > 0 && s.now().Sub(s.finished[0].at) > s.maxAge {
		s.evict()
	}
}

func (s *results) evict() {
	oldest := s.finished[0]
	s.finished = s.finished[1:]
	s.used -= oldest.size()
	if s.byKey[oldest.key] == oldest {
		delete(s.byKey, oldest.key)
	}
}

func validKey(key string) bool {
	return key != "" && len(key) <= maxKeyBytes && !strings.ContainsFunc(key, func(r rune) bool { return r < 0x21 || r > 0x7e })
}

func (a *API) idempotent(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get(idempotencyHeader)
		if key == "" {
			next(w, r)
			return
		}
		if !validKey(key) {
			writeError(w, toAPIError(invalid("%s must be 1 to %d visible ASCII characters", idempotencyHeader, maxKeyBytes)))
			return
		}
		content, err := a.readBody(w, r, http.NewResponseController(w))
		if err != nil {
			writeError(w, toAPIError(err))
			return
		}
		var shape struct {
			Stream bool `json:"stream"`
		}
		if json.Unmarshal(content, &shape) == nil && shape.Stream {
			writeError(w, toAPIError(invalid("%s works with requests that do not stream", idempotencyHeader)))
			return
		}
		fingerprint := sha256.Sum256([]byte(r.URL.Path + "\n" + string(content)))
		for {
			current, owner, conflict := a.results.claim(key, fingerprint)
			if conflict {
				writeError(w, apiError{http.StatusUnprocessableEntity, "invalid_request_error", "this " + idempotencyHeader + " was used for a different request"})
				return
			}
			if owner {
				recorded := &recorder{ResponseWriter: w, header: make(http.Header), status: http.StatusOK}
				r.Body = io.NopCloser(bytes.NewReader(content))
				next(recorded, r)
				a.results.settle(current, recorded.status, recorded.header, recorded.body.Bytes())
				replay(w, current, false)
				return
			}
			select {
			case <-current.done:
			case <-r.Context().Done():
				return
			}
			if current.kept {
				replay(w, current, true)
				return
			}
		}
	}
}

func replay(w http.ResponseWriter, current *result, replayed bool) {
	for name, values := range current.header {
		w.Header()[name] = values
	}
	if replayed {
		w.Header().Set(replayedHeader, "true")
	}
	w.WriteHeader(current.status)
	w.Write(current.body)
}

type recorder struct {
	http.ResponseWriter
	header  http.Header
	status  int
	written bool
	body    bytes.Buffer
}

func (r *recorder) Header() http.Header { return r.header }

func (r *recorder) WriteHeader(status int) {
	if !r.written {
		r.status, r.written = status, true
	}
}

func (r *recorder) Write(content []byte) (int, error) {
	r.written = true
	return r.body.Write(content)
}

func (r *recorder) FlushError() error { return nil }

func (r *recorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }
