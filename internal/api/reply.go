package api

import (
	"crypto/rand"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
	"github.com/darved2305/Tessera/internal/coordinator"
)

type reply struct {
	w            http.ResponseWriter
	control      *http.ResponseController
	writeTimeout time.Duration
	id           string
	created      int64
	model        string
	stream       bool
	includeUsage bool
	started      bool
}

func newReply(w http.ResponseWriter, control *http.ResponseController, body chatRequest, writeTimeout time.Duration) *reply {
	return &reply{
		w:            w,
		control:      control,
		writeTimeout: writeTimeout,
		id:           "chatcmpl-" + rand.Text(),
		created:      time.Now().Unix(),
		model:        body.Model,
		stream:       body.Stream,
		includeUsage: body.StreamOptions != nil && body.StreamOptions.IncludeUsage,
	}
}

func identify(w http.ResponseWriter, worker string, attempts int) {
	w.Header().Set("Tessera-Worker", worker)
	w.Header().Set("Tessera-Attempts", strconv.Itoa(attempts))
}

// identifyAnswer also reports, for an answer sent whole, the model file that
// answered, how long it waited for a worker and how long the scheduler
// expected it to take.
func identifyAnswer(w http.ResponseWriter, answer coordinator.Answer) {
	identify(w, answer.Worker, answer.Attempts)
	w.Header().Set("Tessera-Model-Sha256", answer.Model)
	w.Header().Set("Tessera-Queued-Ms", strconv.FormatInt(answer.Queued.Milliseconds(), 10))
	w.Header().Set("Tessera-Predicted-Ms", strconv.FormatInt(answer.Predicted.Milliseconds(), 10))
}

func (r *reply) text(worker string, attempts int, output *tesserav1.Output) error {
	if !r.started {
		identify(r.w, worker, attempts)
		if err := r.begin(); err != nil {
			return err
		}
	}
	delta := map[string]any{}
	if output.GetText() != "" {
		delta["content"] = output.GetText()
	}
	if output.GetReasoning() != "" {
		delta["reasoning_content"] = output.GetReasoning()
	}
	return r.event(r.chunk(delta, nil))
}

func (r *reply) begin() error {
	r.started = true
	r.w.Header().Set("Content-Type", "text/event-stream")
	r.w.Header().Set("Cache-Control", "no-cache")
	r.w.WriteHeader(http.StatusOK)
	return r.event(r.chunk(map[string]any{"role": "assistant", "content": ""}, nil))
}

func (r *reply) finish(answer coordinator.Answer) {
	finished := answer.Finished
	usage := map[string]any{
		"prompt_tokens":         finished.PromptTokens,
		"completion_tokens":     finished.GeneratedTokens,
		"total_tokens":          finished.PromptTokens + finished.GeneratedTokens,
		"prompt_tokens_details": map[string]any{"cached_tokens": finished.CachedPromptTokens},
	}
	r.control.SetWriteDeadline(time.Now().Add(r.writeTimeout))
	if !r.stream {
		identifyAnswer(r.w, answer)
		message := map[string]any{"role": "assistant", "content": answer.Text}
		if answer.Reasoning != "" {
			message["reasoning_content"] = answer.Reasoning
		}
		writeJSON(r.w, http.StatusOK, map[string]any{
			"id": r.id, "object": "chat.completion", "created": r.created, "model": r.model, "usage": usage,
			"choices": []any{map[string]any{
				"index": 0, "finish_reason": finished.FinishReason,
				"message": message,
			}},
		})
		return
	}
	if !r.started {
		identify(r.w, answer.Worker, answer.Attempts)
		if r.begin() != nil {
			return
		}
	}
	if r.event(r.chunk(map[string]any{}, finished.FinishReason)) != nil {
		return
	}
	if r.includeUsage {
		last := r.chunk(nil, nil)
		last["choices"], last["usage"] = []any{}, usage
		if r.event(last) != nil {
			return
		}
	}
	r.write("data: [DONE]\n\n")
}

func (r *reply) fail(failure apiError) {
	if !r.started {
		r.control.SetWriteDeadline(time.Now().Add(r.writeTimeout))
		writeError(r.w, failure)
		return
	}
	r.event(map[string]any{"error": failure})
}

func (r *reply) chunk(delta map[string]any, finishReason any) map[string]any {
	return map[string]any{
		"id": r.id, "object": "chat.completion.chunk", "created": r.created, "model": r.model,
		"choices": []any{map[string]any{"index": 0, "delta": delta, "finish_reason": finishReason}},
	}
}

func (r *reply) event(value any) error {
	encoded, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return r.write("data: " + string(encoded) + "\n\n")
}

func (r *reply) write(text string) error {
	return writeStream(r.w, r.control, r.writeTimeout, text)
}

func writeStream(w http.ResponseWriter, control *http.ResponseController, timeout time.Duration, text string) error {
	if err := control.SetWriteDeadline(time.Now().Add(timeout)); err != nil {
		return err
	}
	if _, err := fmt.Fprint(w, text); err != nil {
		return err
	}
	return control.Flush()
}
