package api

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/darved2305/Tessera/internal/batch"
	"github.com/darved2305/Tessera/internal/jobs"
)

const BatchesPath = "/tessera/batches"

type SavedBatch struct {
	ID           string     `json:"id"`
	State        string     `json:"state"`
	Created      time.Time  `json:"created"`
	Deadline     time.Time  `json:"deadline"`
	Finished     *time.Time `json:"finished,omitempty"`
	Total        int        `json:"total"`
	Answered     int        `json:"answered"`
	Failed       int        `json:"failed"`
	Running      int        `json:"running"`
	LastProblem  string     `json:"last_problem,omitempty"`
	AlreadySaved bool       `json:"already_saved,omitempty"`
}

func (a *API) UseBatches(runner *jobs.Runner) { a.saved = runner }

func (a *API) handleBatches(mux *http.ServeMux) {
	mux.Handle("POST "+BatchesPath, a.authenticated(a.submitBatch))
	mux.Handle("GET "+BatchesPath, a.authenticated(a.listBatches))
	mux.Handle("GET "+BatchesPath+"/{id}", a.authenticated(func(w http.ResponseWriter, r *http.Request) {
		found, err := a.saved.Get(r.Context(), r.PathValue("id"))
		a.writeBatch(w, http.StatusOK, found, false, err)
	}))
	mux.Handle("POST "+BatchesPath+"/{id}/cancel", a.authenticated(func(w http.ResponseWriter, r *http.Request) {
		cancelled, err := a.saved.Cancel(r.Context(), r.PathValue("id"))
		a.writeBatch(w, http.StatusOK, cancelled, false, err)
	}))
	mux.Handle("GET "+BatchesPath+"/{id}/results", a.authenticated(a.batchResults))
}

func (a *API) Execute(ctx context.Context, path string, body []byte) *batch.Response {
	recorded := &recorder{header: make(http.Header), status: http.StatusOK}
	handle := map[string]http.HandlerFunc{
		"/v1/chat/completions":      a.complete,
		"/v1/messages":              a.createMessage,
		"/v1/messages/count_tokens": a.countTokens,
	}[path]
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, path, bytes.NewReader(body))
	if handle == nil || err != nil {
		writeError(recorded, toAPIError(invalid("requests to %q cannot be saved", path)))
	} else {
		request.Header.Set(batch.PriorityHeader, batch.Background)
		handle(recorded, request)
	}
	return batch.NewResponse(recorded.status, recorded.header, recorded.body.Bytes())
}

type steadyReader struct {
	io.Reader
	control *http.ResponseController
	timeout time.Duration
}

func (r steadyReader) Read(content []byte) (int, error) {
	r.control.SetReadDeadline(time.Now().Add(r.timeout))
	return r.Reader.Read(content)
}

func (a *API) submitBatch(w http.ResponseWriter, r *http.Request) {
	control := http.NewResponseController(w)
	body := steadyReader{http.MaxBytesReader(w, r.Body, a.config.BatchBytes), control, a.config.WriteTimeout}
	content, err := io.ReadAll(body)
	control.SetReadDeadline(time.Time{})
	if err != nil {
		if _, tooLarge := errors.AsType[*http.MaxBytesError](err); !tooLarge {
			err = invalid("request body: %v", err)
		}
		writeError(w, toAPIError(err))
		return
	}
	items, err := batch.Read(bytes.NewReader(content))
	if err != nil {
		writeError(w, toAPIError(invalid("%v", err)))
		return
	}
	now := time.Now()
	deadline := now.Add(a.config.BatchMaxAge)
	if text := r.URL.Query().Get("deadline"); text != "" {
		wanted, err := time.Parse(time.RFC3339, text)
		if err != nil || !wanted.After(now) {
			writeError(w, toAPIError(invalid("deadline must be an RFC 3339 time in the future")))
			return
		}
		if wanted.Before(deadline) {
			deadline = wanted
		}
	}
	key := r.Header.Get(idempotencyHeader)
	if key == "" {
		key = rand.Text()
	} else if !validKey(key) {
		writeError(w, toAPIError(invalid("%s must be 1 to %d visible ASCII characters", idempotencyHeader, maxKeyBytes)))
		return
	}
	accepted, repeated, err := a.saved.Submit(r.Context(), key, sha256.Sum256(content), deadline, items)
	a.writeBatch(w, http.StatusAccepted, accepted, repeated, err)
}

func (a *API) listBatches(w http.ResponseWriter, r *http.Request) {
	found, err := a.saved.List(r.Context())
	if err != nil {
		a.writeBatchError(w, err)
		return
	}
	listed := []SavedBatch{}
	for _, b := range found {
		listed = append(listed, describeBatch(b))
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": listed})
}

func (a *API) batchResults(w http.ResponseWriter, r *http.Request) {
	after := 0
	if text := r.URL.Query().Get("after"); text != "" {
		var err error
		if after, err = strconv.Atoi(text); err != nil || after < 0 {
			writeError(w, toAPIError(invalid("after must be the number of results already read")))
			return
		}
	}
	id := r.PathValue("id")
	if _, err := a.saved.Get(r.Context(), id); err != nil {
		a.writeBatchError(w, err)
		return
	}
	results, err := a.saved.Results(r.Context(), id, after)
	if err != nil {
		a.writeBatchError(w, err)
		return
	}
	http.NewResponseController(w).SetWriteDeadline(time.Now().Add(a.config.WriteTimeout))
	w.Header().Set("Content-Type", "application/jsonl")
	for _, line := range results {
		if _, err := w.Write(append(line, '\n')); err != nil {
			return
		}
	}
}

func (a *API) writeBatch(w http.ResponseWriter, status int, b jobs.Batch, repeated bool, err error) {
	if err != nil {
		a.writeBatchError(w, err)
		return
	}
	described := describeBatch(b)
	described.AlreadySaved = repeated
	writeJSON(w, status, described)
}

func (a *API) writeBatchError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, jobs.ErrNotFound):
		writeError(w, apiError{http.StatusNotFound, "not_found_error", jobs.ErrNotFound.Error()})
	case errors.Is(err, jobs.ErrKeyReused):
		writeError(w, apiError{http.StatusUnprocessableEntity, "invalid_request_error", jobs.ErrKeyReused.Error()})
	case errors.Is(err, jobs.ErrFull):
		writeError(w, apiError{http.StatusInsufficientStorage, "storage_error", jobs.ErrFull.Error()})
	default:
		a.logger.Error("saved batches", "error", err)
		writeError(w, apiError{http.StatusInternalServerError, "server_error", "the coordinator could not read or save the batch"})
	}
}

func describeBatch(b jobs.Batch) SavedBatch {
	described := SavedBatch{ID: b.ID, Created: b.Created, Deadline: b.Deadline, Total: b.Total, Answered: b.Done - b.Failed, Failed: b.Failed,
		Running: b.Running, LastProblem: strings.ToValidUTF8(b.LastError, "")}
	switch {
	case b.Cancelled:
		described.State = "cancelled"
	case !b.Finished.IsZero():
		described.State = "finished"
	case b.Running > 0:
		described.State = "running"
	default:
		described.State = "waiting"
	}
	if !b.Finished.IsZero() {
		described.Finished = &b.Finished
	}
	if described.Finished != nil {
		described.LastProblem = ""
	}
	return described
}

func (s SavedBatch) Done() int { return s.Answered + s.Failed }

func DecodeBatch(content []byte) (SavedBatch, error) {
	var saved SavedBatch
	err := json.Unmarshal(content, &saved)
	return saved, err
}
