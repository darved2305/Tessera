package api

import (
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
	"github.com/darved2305/Tessera/internal/coordinator"
	"github.com/darved2305/Tessera/internal/prefix"
)

var (
	messageFields = []string{"model", "messages", "system", "tools", "tool_choice", "max_tokens", "temperature", "top_p", "top_k", "stop_sequences", "stream", "thinking"}
	chatFields    = []string{"model", "messages", "tools", "tool_choice", "parallel_tool_calls", "response_format", "max_tokens", "max_completion_tokens",
		"temperature", "top_p", "stop", "seed", "n", "stream", "stream_options", "reasoning_effort", "frequency_penalty", "presence_penalty"}
	extendedChatFields = []string{"tools", "tool_choice", "parallel_tool_calls", "response_format", "top_p", "stop", "seed",
		"reasoning_effort", "frequency_penalty", "presence_penalty"}
	hostedOnlyFields = []string{"metadata", "prompt_cache_key", "prompt_cache_retention", "safety_identifier", "service_tier", "store", "user"}
)

const (
	ignoredHeader   = "Tessera-Ignored-Fields"
	maxTokensHeader = "Tessera-Max-Tokens"
)

func adaptChat(w http.ResponseWriter, body map[string]any) {
	var ignored []string
	for _, field := range hostedOnlyFields {
		if _, present := body[field]; present {
			delete(body, field)
			ignored = append(ignored, field)
		}
	}
	if len(ignored) > 0 {
		w.Header().Set(ignoredHeader, strings.Join(ignored, ", "))
	}
	messages, _ := body["messages"].([]any)
	for _, message := range messages {
		if fields, ok := message.(map[string]any); ok && fields["role"] == "developer" {
			fields["role"] = "system"
		}
	}
}

func (a *API) readBody(w http.ResponseWriter, r *http.Request, control *http.ResponseController) ([]byte, error) {
	control.SetReadDeadline(time.Now().Add(a.config.WriteTimeout))
	defer control.SetReadDeadline(time.Time{})
	content, err := io.ReadAll(http.MaxBytesReader(w, r.Body, tesserav1.MaxPromptBytes))
	if err == nil {
		return content, nil
	}
	if _, tooLarge := errors.AsType[*http.MaxBytesError](err); tooLarge {
		return nil, err
	}
	return nil, invalid("request body: %v", err)
}

func needsForward(body map[string]any) bool {
	if slices.ContainsFunc(extendedChatFields, func(field string) bool { return body[field] != nil }) {
		return true
	}
	messages, _ := body["messages"].([]any)
	return slices.ContainsFunc(messages, func(message any) bool {
		fields, _ := message.(map[string]any)
		_, structured := fields["content"].([]any)
		return structured || fields["role"] == "tool" || fields["tool_calls"] != nil
	})
}

func (a *API) createMessage(w http.ResponseWriter, r *http.Request) {
	a.forward(w, r, tesserav1.API_API_MESSAGES)
}

func (a *API) countTokens(w http.ResponseWriter, r *http.Request) {
	a.forward(w, r, tesserav1.API_API_COUNT_TOKENS)
}

func (a *API) forward(w http.ResponseWriter, r *http.Request, kind tesserav1.API) {
	control := http.NewResponseController(w)
	content, err := a.readBody(w, r, control)
	if err != nil {
		writeForwardError(w, kind, toAPIError(err))
		return
	}
	body, err := prefix.DecodeBody(content)
	if err != nil {
		writeForwardError(w, kind, toAPIError(invalid("%v", err)))
		return
	}
	a.forwardBody(w, r, control, kind, body)
}

func (a *API) forwardBody(w http.ResponseWriter, r *http.Request, control *http.ResponseController, kind tesserav1.API, body map[string]any) {
	request, custom, err := a.forwardRequest(w, kind, body)
	if err == nil {
		request.Background, err = background(r)
	}
	if err == nil {
		var cancel func()
		if r, cancel, err = a.limit(r); err == nil {
			defer cancel()
		}
	}
	if err != nil {
		writeForwardError(w, kind, toAPIError(err))
		return
	}
	reply := &forwardReply{w: w, control: control, writeTimeout: a.config.WriteTimeout, kind: kind, model: request.Model, limit: int(request.MaxTokens),
		custom: customCalls{names: custom, items: map[string]bool{}}}
	answer, err := a.generator.Generate(r.Context(), request, reply.event)
	if err != nil {
		reply.fail(toAPIError(err))
		return
	}
	reply.finish(answer, request.Stream)
}

func (a *API) forwardRequest(w http.ResponseWriter, kind tesserav1.API, body map[string]any) (coordinator.Request, map[string]bool, error) {
	if kind == tesserav1.API_API_RESPONSES {
		return a.responseRequest(w, body)
	}
	request, err := a.otherRequest(w, kind, body)
	return request, nil, err
}

func (a *API) otherRequest(w http.ResponseWriter, kind tesserav1.API, body map[string]any) (coordinator.Request, error) {
	allowed := messageFields
	if kind == tesserav1.API_API_CHAT {
		allowed = chatFields
		for field := range body {
			if !slices.Contains(allowed, field) {
				return coordinator.Request{}, invalid("unknown field %q", field)
			}
		}
	}
	maps.DeleteFunc(body, func(field string, _ any) bool { return !slices.Contains(allowed, field) })
	model, _ := body["model"].(string)
	messages, _ := body["messages"].([]any)
	if model == "" || len(messages) == 0 || len(messages) > a.config.MaxMessages {
		return coordinator.Request{}, invalid("a model and 1 to %d messages are required", a.config.MaxMessages)
	}
	if count, present := body["n"]; present && count != json.Number("1") {
		return coordinator.Request{}, invalid("n must be 1")
	}
	stream, isBool := body["stream"].(bool)
	if body["stream"] != nil && !isBool {
		return coordinator.Request{}, invalid("stream must be true or false")
	}
	if kind == tesserav1.API_API_COUNT_TOKENS {
		stream = false
		body["stream"] = false
	}
	limit, err := a.outputLimit(w, body, "max_tokens", "max_completion_tokens")
	if err != nil {
		return coordinator.Request{}, err
	}
	return encodeRequest(model, limit, stream, kind, body)
}

func (a *API) responseRequest(w http.ResponseWriter, body map[string]any) (coordinator.Request, map[string]bool, error) {
	model, _ := body["model"].(string)
	if model == "" {
		return coordinator.Request{}, nil, invalid("a model is required")
	}
	custom, err := adaptResponse(w, body, a.config.MaxMessages)
	if err != nil {
		return coordinator.Request{}, nil, err
	}
	stream, isBool := body["stream"].(bool)
	if body["stream"] != nil && !isBool {
		return coordinator.Request{}, nil, invalid("stream must be true or false")
	}
	limit, err := a.outputLimit(w, body, "max_output_tokens")
	if err != nil {
		return coordinator.Request{}, nil, err
	}
	delete(body, "max_tokens")
	body["max_output_tokens"] = limit
	request, err := encodeRequest(model, limit, stream, tesserav1.API_API_RESPONSES, body)
	return request, custom, err
}

func encodeRequest(model string, limit int, stream bool, kind tesserav1.API, body map[string]any) (coordinator.Request, error) {
	encoded, err := json.Marshal(body)
	if err != nil {
		return coordinator.Request{}, invalid("request body: %v", err)
	}
	return coordinator.Request{Model: model, MaxTokens: uint32(limit), Stream: stream, API: kind, Body: body, EncodedBody: encoded}, nil
}

func (a *API) outputLimit(w http.ResponseWriter, body map[string]any, fields ...string) (int, error) {
	limit := a.config.MaxOutputTokens
	for _, field := range fields {
		value, present := body[field]
		if !present {
			continue
		}
		number, _ := value.(json.Number)
		requested, err := number.Int64()
		if err != nil || requested < 1 {
			return 0, invalid("%s must be a positive number", field)
		}
		if requested > int64(limit) {
			w.Header().Set(maxTokensHeader, strconv.Itoa(limit))
		}
		limit = int(min(requested, int64(limit)))
		delete(body, field)
	}
	body["max_tokens"] = limit
	return limit, nil
}

type forwardReply struct {
	w            http.ResponseWriter
	control      *http.ResponseController
	writeTimeout time.Duration
	kind         tesserav1.API
	model        string
	limit        int
	custom       customCalls
	started      bool
}

func (r *forwardReply) event(worker string, attempts int, output *tesserav1.Output) error {
	if !r.started {
		r.started = true
		identify(r.w, worker, attempts)
		r.w.Header().Set("Content-Type", "text/event-stream")
		r.w.Header().Set("Cache-Control", "no-cache")
		r.w.WriteHeader(http.StatusOK)
	}
	kind, data, err := r.clean(output.GetEvent())
	if err != nil || data == nil {
		return err
	}
	return r.send(kind, data)
}

func (r *forwardReply) send(kind string, data []byte) error {
	if r.kind == tesserav1.API_API_MESSAGES || r.kind == tesserav1.API_API_RESPONSES {
		return writeStream(r.w, r.control, r.writeTimeout, "event: "+kind+"\ndata: "+string(data)+"\n\n")
	}
	return writeStream(r.w, r.control, r.writeTimeout, "data: "+string(data)+"\n\n")
}

func (r *forwardReply) clean(data []byte) (string, []byte, error) {
	event, err := prefix.DecodeBody(data)
	if err != nil {
		return "", nil, err
	}
	delete(event, "timings")
	delete(event, "system_fingerprint")
	if event["model"] != nil {
		event["model"] = r.model
	}
	for _, field := range []string{"message", "response"} {
		if inner, ok := event[field].(map[string]any); ok && inner["model"] != nil {
			inner["model"] = r.model
		}
	}
	kind, _ := event["type"].(string)
	if r.kind == tesserav1.API_API_RESPONSES {
		kind = r.markResponseCut(kind, event)
		if !r.custom.rewrite(kind, event) {
			return kind, nil, nil
		}
	}
	encoded, err := json.Marshal(event)
	return kind, encoded, err
}

func (r *forwardReply) markResponseCut(kind string, event map[string]any) string {
	if kind == "" && event["object"] == "response" {
		markCut(event, r.limit)
		return kind
	}
	response, _ := event["response"].(map[string]any)
	if kind != "response.completed" || response == nil {
		return kind
	}
	if markCut(response, r.limit); response["status"] == "incomplete" {
		kind = "response.incomplete"
		event["type"] = kind
	}
	return kind
}

func (r *forwardReply) finish(answer coordinator.Answer, stream bool) {
	if stream {
		if r.kind == tesserav1.API_API_CHAT {
			writeStream(r.w, r.control, r.writeTimeout, "data: [DONE]\n\n")
		}
		return
	}
	_, data, err := r.clean(answer.Event)
	if err != nil {
		r.fail(toAPIError(err))
		return
	}
	identifyAnswer(r.w, answer)
	r.control.SetWriteDeadline(time.Now().Add(r.writeTimeout))
	r.w.Header().Set("Content-Type", "application/json")
	r.w.Write(append(data, '\n'))
}

func (r *forwardReply) fail(failure apiError) {
	if !r.started {
		r.control.SetWriteDeadline(time.Now().Add(r.writeTimeout))
		writeForwardError(r.w, r.kind, failure)
		return
	}
	failed, name := forwardError(r.kind, failure), "error"
	if r.kind == tesserav1.API_API_RESPONSES {
		failed, name = responseFailure(r.model, failure), "response.failed"
	}
	encoded, err := json.Marshal(failed)
	if err != nil {
		return
	}
	r.send(name, encoded)
}

func forwardError(kind tesserav1.API, failure apiError) map[string]any {
	if kind == tesserav1.API_API_CHAT {
		return map[string]any{"error": failure}
	}
	if kind == tesserav1.API_API_RESPONSES {
		return map[string]any{"error": map[string]any{"type": failure.Type, "code": responseErrorCode(failure), "message": failure.Message}}
	}
	names := map[int]string{
		http.StatusUnauthorized:          "authentication_error",
		http.StatusBadRequest:            "invalid_request_error",
		http.StatusUnprocessableEntity:   "invalid_request_error",
		http.StatusConflict:              "invalid_request_error",
		http.StatusRequestEntityTooLarge: "request_too_large",
		http.StatusTooManyRequests:       "rate_limit_error",
		http.StatusServiceUnavailable:    "overloaded_error",
	}
	name, known := names[failure.status]
	if !known {
		name = "api_error"
	}
	return map[string]any{"type": "error", "error": map[string]any{"type": name, "message": failure.Message}}
}

func writeForwardError(w http.ResponseWriter, kind tesserav1.API, failure apiError) {
	if failure.status == http.StatusServiceUnavailable || failure.status == http.StatusTooManyRequests {
		w.Header().Set("Retry-After", retryAfter)
	}
	writeJSON(w, failure.status, forwardError(kind, failure))
}
