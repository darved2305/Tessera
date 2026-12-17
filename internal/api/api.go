package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"time"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
	"github.com/darved2305/Tessera/internal/batch"
	"github.com/darved2305/Tessera/internal/coordinator"
	"github.com/darved2305/Tessera/internal/jobs"
	"github.com/darved2305/Tessera/internal/prefix"
)

const (
	maxHeaderBytes = 16 << 10
	deadlineHeader = "Tessera-Deadline-Ms"
	retryAfter     = "2"
)

type Config struct {
	RequestTimeout  time.Duration
	WriteTimeout    time.Duration
	MaxOutputTokens int
	MaxMessages     int
	HeaderTimeout   time.Duration
	IdleTimeout     time.Duration
	ResultBytes     int
	ResultAge       time.Duration
	BatchBytes      int64
	BatchMaxAge     time.Duration
}

type generator interface {
	Generate(ctx context.Context, request coordinator.Request, emit coordinator.Emit) (coordinator.Answer, error)
	Models() []coordinator.ServedModel
}

type API struct {
	config    Config
	generator generator
	authorize func(header string) bool
	logger    *slog.Logger
	results   *results
	saved     *jobs.Runner
}

func New(config Config, generator generator, authorize func(string) bool, logger *slog.Logger) *API {
	return &API{config: config, generator: generator, authorize: authorize, logger: logger,
		results: newResults(config.ResultBytes, config.ResultAge)}
}

func (a *API) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		io.WriteString(w, "ok\n")
	})
	mux.Handle("GET /v1/models", a.authenticated(a.listModels))
	mux.Handle("POST /v1/chat/completions", a.authenticated(a.idempotent(a.complete)))
	mux.Handle("POST /v1/messages", a.authenticated(a.idempotent(a.createMessage)))
	mux.Handle("POST /v1/messages/count_tokens", a.authenticated(a.idempotent(a.countTokens)))
	mux.Handle("POST /v1/responses", a.authenticated(a.idempotent(a.createResponse)))
	if a.saved != nil {
		a.handleBatches(mux)
	}
	return mux
}

func (a *API) Serve(ctx context.Context, listener net.Listener, shutdownTimeout time.Duration) error {
	requests, cancelRequests := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelRequests()
	server := &http.Server{
		Handler:           a.Handler(),
		ReadHeaderTimeout: a.config.HeaderTimeout,
		IdleTimeout:       a.config.IdleTimeout,
		MaxHeaderBytes:    maxHeaderBytes,
		BaseContext:       func(net.Listener) context.Context { return requests },
		ErrorLog:          slog.NewLogLogger(a.logger.Handler(), slog.LevelDebug),
	}
	stopped := make(chan struct{})
	stopWatching := context.AfterFunc(ctx, func() {
		defer close(stopped)
		deadline, cancel := context.WithTimeout(requests, shutdownTimeout)
		defer cancel()
		if err := server.Shutdown(deadline); err != nil {
			a.logger.Warn("stopping with unfinished requests")
			cancelRequests()
			server.Close()
		}
	})
	err := server.Serve(listener)
	if !stopWatching() {
		<-stopped
	}
	if errors.Is(err, http.ErrServerClosed) || ctx.Err() != nil {
		return nil
	}
	return fmt.Errorf("serve API: %w", err)
}

func (a *API) authenticated(next http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		header := r.Header.Get("Authorization")
		if key := r.Header.Get("X-Api-Key"); header == "" && key != "" {
			header = "Bearer " + key
		}
		if !a.authorize(header) {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeError(w, apiError{status: http.StatusUnauthorized, Type: "authentication_error", Message: "a valid API key is required"})
			return
		}
		next(w, r)
	})
}

func (a *API) listModels(w http.ResponseWriter, _ *http.Request) {
	type entry struct {
		ID                 string `json:"id"`
		Object             string `json:"object"`
		SHA256             string `json:"sha256"`
		Context            int    `json:"context_length"`
		MaxOutputTokens    int    `json:"max_output_tokens"`
		Workers            int    `json:"workers"`
		SavesConversations bool   `json:"saves_conversations"`
	}
	entries := []entry{}
	for _, model := range a.generator.Models() {
		entries = append(entries, entry{ID: model.Name, Object: "model", SHA256: model.SHA256, Context: model.Context,
			MaxOutputTokens: a.config.MaxOutputTokens, Workers: model.Workers, SavesConversations: model.SavesConversations})
	}
	writeJSON(w, http.StatusOK, map[string]any{"object": "list", "data": entries})
}

type chatRequest struct {
	Model    string `json:"model"`
	Messages []struct {
		Role    string `json:"role"`
		Content string `json:"content"`
	} `json:"messages"`
	MaxTokens           *int     `json:"max_tokens"`
	MaxCompletionTokens *int     `json:"max_completion_tokens"`
	Temperature         *float64 `json:"temperature"`
	Choices             *int     `json:"n"`
	Stream              bool     `json:"stream"`
	StreamOptions       *struct {
		IncludeUsage bool `json:"include_usage"`
	} `json:"stream_options"`
}

func (a *API) complete(w http.ResponseWriter, r *http.Request) {
	control := http.NewResponseController(w)
	content, err := a.readBody(w, r, control)
	if err != nil {
		writeError(w, toAPIError(err))
		return
	}
	if fields, err := prefix.DecodeBody(content); err == nil {
		adaptChat(w, fields)
		if needsForward(fields) {
			a.forwardBody(w, r, control, tesserav1.API_API_CHAT, fields)
			return
		}
		if content, err = json.Marshal(fields); err != nil {
			writeError(w, toAPIError(invalid("request body: %v", err)))
			return
		}
	}
	body, request, err := a.decode(w, content)
	if err != nil {
		writeError(w, toAPIError(err))
		return
	}
	request.Background, err = background(r)
	if err != nil {
		writeError(w, toAPIError(err))
		return
	}
	r, cancel, err := a.limit(r)
	if err != nil {
		writeError(w, toAPIError(err))
		return
	}
	defer cancel()
	reply := newReply(w, control, body, a.config.WriteTimeout)
	answer, err := a.generator.Generate(r.Context(), request, reply.text)
	if err != nil {
		reply.fail(toAPIError(err))
		return
	}
	reply.finish(answer)
}

func (a *API) limit(r *http.Request) (*http.Request, context.CancelFunc, error) {
	timeout, err := a.deadline(r)
	if err != nil {
		return r, nil, err
	}
	ctx, cancel := context.WithTimeout(r.Context(), timeout)
	return r.WithContext(ctx), cancel, nil
}

func background(r *http.Request) (bool, error) {
	switch r.Header.Get(batch.PriorityHeader) {
	case "", "normal":
		return false, nil
	case batch.Background:
		return true, nil
	default:
		return false, invalid("%s must be normal or %s", batch.PriorityHeader, batch.Background)
	}
}

func (a *API) deadline(r *http.Request) (time.Duration, error) {
	text := r.Header.Get(deadlineHeader)
	if text == "" {
		return a.config.RequestTimeout, nil
	}
	value, err := strconv.ParseInt(text, 10, 64)
	if err != nil || value < 1 {
		return 0, invalid("%s must be a positive number of milliseconds", deadlineHeader)
	}
	return min(time.Duration(min(value, int64(a.config.RequestTimeout/time.Millisecond)))*time.Millisecond, a.config.RequestTimeout), nil
}

func (a *API) decode(w http.ResponseWriter, content []byte) (chatRequest, coordinator.Request, error) {
	var body chatRequest
	decoder := json.NewDecoder(bytes.NewReader(content))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&body); err != nil {
		return body, coordinator.Request{}, invalid("request body: %v", err)
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return body, coordinator.Request{}, invalid("request body has data after the JSON object")
	}
	request := coordinator.Request{Model: body.Model, Stream: body.Stream, Temperature: 1, MaxTokens: uint32(a.config.MaxOutputTokens)}
	if body.Model == "" || len(body.Messages) == 0 || len(body.Messages) > a.config.MaxMessages {
		return body, request, invalid("a model and 1 to %d messages are required", a.config.MaxMessages)
	}
	for i, message := range body.Messages {
		if message.Role != "system" && message.Role != "user" && message.Role != "assistant" {
			return body, request, invalid("messages[%d].role must be system, user or assistant", i)
		}
		request.Messages = append(request.Messages, &tesserav1.ChatMessage{Role: message.Role, Content: message.Content})
	}
	if body.Choices != nil && *body.Choices != 1 {
		return body, request, invalid("n must be 1")
	}
	limit := body.MaxCompletionTokens
	if limit == nil {
		limit = body.MaxTokens
	}
	if limit != nil {
		if *limit < 1 {
			return body, request, invalid("the output limit must be a positive number")
		}
		if *limit > a.config.MaxOutputTokens {
			w.Header().Set(maxTokensHeader, strconv.Itoa(a.config.MaxOutputTokens))
		}
		request.MaxTokens = uint32(min(*limit, a.config.MaxOutputTokens))
	}
	if body.Temperature != nil {
		if *body.Temperature < 0 || *body.Temperature > 2 {
			return body, request, invalid("temperature must be 0 to 2")
		}
		request.Temperature = *body.Temperature
	}
	return body, request, nil
}

type invalidRequest struct{ message string }

func (e invalidRequest) Error() string { return e.message }

func invalid(format string, arguments ...any) error {
	return invalidRequest{message: fmt.Sprintf(format, arguments...)}
}

type apiError struct {
	status  int
	Type    string `json:"type"`
	Message string `json:"message"`
}

func toAPIError(err error) apiError {
	if bad, ok := errors.AsType[invalidRequest](err); ok {
		return apiError{http.StatusBadRequest, "invalid_request_error", bad.message}
	}
	if large, ok := errors.AsType[*http.MaxBytesError](err); ok {
		return apiError{http.StatusRequestEntityTooLarge, "invalid_request_error", fmt.Sprintf("the request is larger than %d bytes", large.Limit)}
	}
	for _, known := range []struct {
		cause  error
		status int
		kind   string
	}{
		{coordinator.ErrInterrupted, http.StatusBadGateway, "interrupted_error"},
		{coordinator.ErrInvalidRequest, http.StatusUnprocessableEntity, "invalid_request_error"},
		{coordinator.ErrAmbiguousModel, http.StatusConflict, "invalid_request_error"},
		{coordinator.ErrNoWorker, http.StatusServiceUnavailable, "unavailable_error"},
		{coordinator.ErrUnsupportedAPI, http.StatusNotImplemented, "unsupported_error"},
		{coordinator.ErrNotApproved, http.StatusForbidden, "permission_error"},
		{coordinator.ErrQueueFull, http.StatusTooManyRequests, "overloaded_error"},
		{coordinator.ErrQueueTimeout, http.StatusServiceUnavailable, "unavailable_error"},
		{context.DeadlineExceeded, http.StatusGatewayTimeout, "timeout_error"},
		{coordinator.ErrOutputTooLong, http.StatusBadGateway, "worker_error"},
		{coordinator.ErrAttemptFailed, http.StatusBadGateway, "worker_error"},
	} {
		if errors.Is(err, known.cause) {
			message := known.cause.Error()
			if errors.Is(known.cause, context.DeadlineExceeded) {
				message = "the request did not finish before its deadline"
			}
			if errors.Is(known.cause, coordinator.ErrInvalidRequest) {
				message = err.Error()
			}
			return apiError{known.status, known.kind, message}
		}
	}
	return apiError{http.StatusInternalServerError, "server_error", "the request failed"}
}

func writeError(w http.ResponseWriter, failure apiError) {
	if failure.status == http.StatusServiceUnavailable || failure.status == http.StatusTooManyRequests {
		w.Header().Set("Retry-After", retryAfter)
	}
	writeJSON(w, failure.status, map[string]any{"error": failure})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(value)
}
