package replay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

type Speed struct {
	Slots            int
	Context          int
	PromptRate       float64
	OutputRate       float64
	SharedOutputRate float64
	Batch            int
}

const reusedShare = 0.1

type slot struct {
	busy   bool
	tokens []string
	usedAt time.Time
}

type job struct {
	slot   int
	cached int
	prompt int
	left   int
	output int
	made   int
	events chan int
	gone   <-chan struct{}
	began  time.Time
}

type Engine struct {
	speed Speed
	model string
	key   string

	mu      sync.Mutex
	slots   []slot
	waiting []*request
	running []*job
	wake    chan struct{}
}

type request struct {
	tokens []string
	output int
	slot   int
	ready  chan *job
	gone   <-chan struct{}
}

func NewEngine(speed Speed, model, key string) (*Engine, error) {
	if speed.Slots < 1 || speed.Context < 1 || speed.PromptRate <= 0 || speed.OutputRate <= 0 || speed.Batch < 1 ||
		speed.SharedOutputRate <= 0 || speed.SharedOutputRate > speed.OutputRate {
		return nil, fmt.Errorf("a pretend engine needs slots, a context, a batch and speeds, and cannot be faster when shared: %+v", speed)
	}
	return &Engine{speed: speed, model: model, key: key, slots: make([]slot, speed.Slots), wake: make(chan struct{}, 1)}, nil
}

func (e *Engine) Run(ctx context.Context) {
	for {
		e.mu.Lock()
		took := e.step()
		e.mu.Unlock()
		if took == 0 {
			select {
			case <-e.wake:
				continue
			case <-ctx.Done():
				return
			}
		}
		select {
		case <-time.After(took):
		case <-ctx.Done():
			return
		}
		e.mu.Lock()
		e.deliver()
		e.mu.Unlock()
	}
}

func (e *Engine) step() time.Duration {
	e.admit()
	var generating int
	room := e.speed.Batch
	prompt := 0
	for _, j := range e.running {
		if j.left == 0 {
			generating++
			room--
		}
	}
	for _, j := range e.running {
		if j.left > 0 && room > 0 {
			taken := min(j.left, room)
			j.left -= taken
			room -= taken
			prompt += taken
			if j.left == 0 {
				j.made = 1
			}
		} else if j.left == 0 {
			j.made++
		}
	}
	return e.duration(prompt, generating)
}

func (e *Engine) duration(prompt, generating int) time.Duration {
	seconds := float64(prompt) / e.speed.PromptRate
	if generating > 0 {
		alone, shared := 1/e.speed.OutputRate, 1/e.speed.SharedOutputRate
		seconds += alone
		if e.speed.Slots > 1 {
			seconds += (shared - alone) * float64(generating-1) / float64(e.speed.Slots-1)
		}
	}
	return time.Duration(seconds * float64(time.Second))
}

func (e *Engine) deliver() {
	kept := e.running[:0]
	for _, j := range e.running {
		left := false
		select {
		case <-j.gone:
			left = true
		default:
		}
		if !left && j.left == 0 && j.made > 0 {
			j.events <- j.made
		}
		if !left && j.made < j.output {
			kept = append(kept, j)
			continue
		}
		close(j.events)
		held := &e.slots[j.slot]
		held.tokens = held.tokens[:j.prompt-j.left]
		held.busy = false
		e.slots[j.slot].usedAt = time.Now()
	}
	clear(e.running[len(kept):])
	e.running = kept
}

func (e *Engine) admit() {
	kept := e.waiting[:0]
	for _, r := range e.waiting {
		select {
		case <-r.gone:
			close(r.ready)
			continue
		default:
		}
		chosen := e.choose(r)
		if chosen < 0 {
			kept = append(kept, r)
			continue
		}
		cached := min(shared(e.slots[chosen].tokens, r.tokens), len(r.tokens)-1)
		e.slots[chosen] = slot{busy: true, tokens: r.tokens}
		j := &job{slot: chosen, cached: cached, prompt: len(r.tokens), left: len(r.tokens) - cached, output: r.output, events: make(chan int, r.output), gone: r.gone, began: time.Now()}
		e.running = append(e.running, j)
		r.ready <- j
	}
	clear(e.waiting[len(kept):])
	e.waiting = kept
}

func (e *Engine) choose(r *request) int {
	if r.slot >= 0 {
		if e.slots[r.slot].busy {
			return -1
		}
		return r.slot
	}
	best, length := -1, int(reusedShare*float64(len(r.tokens)))
	for i, s := range e.slots {
		if !s.busy && len(s.tokens) > 0 && shared(s.tokens, r.tokens) > length {
			best, length = i, shared(s.tokens, r.tokens)
		}
	}
	if best >= 0 {
		return best
	}
	for i, s := range e.slots {
		if !s.busy && (best < 0 || s.usedAt.Before(e.slots[best].usedAt)) {
			best = i
		}
	}
	return best
}

func shared(known, wanted []string) int {
	same := 0
	for same < min(len(known), len(wanted)) && known[same] == wanted[same] {
		same++
	}
	return same
}

func (e *Engine) Handler() http.Handler {
	mux := http.NewServeMux()
	reply := func(value func() any) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(value())
		}
	}
	mux.HandleFunc("GET /health", reply(func() any { return map[string]string{"status": "ok"} }))
	mux.HandleFunc("GET /v1/models", reply(func() any {
		name := e.model[strings.LastIndexByte(e.model, '/')+1:]
		return map[string]any{"object": "list", "data": []any{map[string]any{"id": name, "object": "model", "owned_by": "llamacpp"}}}
	}))
	mux.HandleFunc("GET /props", reply(func() any {
		return map[string]any{"build_info": "pretend", "model_path": e.model, "total_slots": e.speed.Slots,
			"default_generation_settings": map[string]any{"n_ctx": e.speed.Context}}
	}))
	mux.HandleFunc("GET /slots", reply(func() any {
		e.mu.Lock()
		defer e.mu.Unlock()
		var slots []map[string]any
		for i := range e.slots {
			slots = append(slots, map[string]any{"id": i, "is_processing": e.slots[i].busy})
		}
		return slots
	}))
	mux.HandleFunc("POST /v1/chat/completions", e.chat)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if e.key != "" && r.URL.Path != "/health" && r.Header.Get("Authorization") != "Bearer "+e.key {
			http.Error(w, `{"error":{"code":401,"message":"wrong key"}}`, http.StatusUnauthorized)
			return
		}
		mux.ServeHTTP(w, r)
	})
}

type Work struct {
	Prompt, Cached, Output     int
	PromptTime, GenerationTime time.Duration
}

type Refusal string

func (r Refusal) Error() string { return string(r) }

func (e *Engine) Answer(ctx context.Context, messages []Message, output int, slot *int, emit func(text string) error) (Work, error) {
	asked := &request{output: output, slot: -1, ready: make(chan *job, 1), gone: ctx.Done()}
	for _, message := range messages {
		asked.tokens = append(asked.tokens, "<"+message.Role+">")
		asked.tokens = append(asked.tokens, strings.Fields(message.Content)...)
	}
	switch {
	case output < 1 || len(messages) == 0:
		return Work{}, Refusal("a pretend engine needs messages and max_tokens")
	case len(asked.tokens) >= e.speed.Context:
		return Work{}, Refusal(fmt.Sprintf("request (%d tokens) exceeds the available context size (%d tokens)", len(asked.tokens), e.speed.Context))
	case slot != nil && (*slot < 0 || *slot >= e.speed.Slots):
		return Work{}, Refusal("no such slot")
	case slot != nil:
		asked.slot = *slot
	}
	asked.output = min(output, e.speed.Context-len(asked.tokens))
	e.mu.Lock()
	e.waiting = append(e.waiting, asked)
	e.mu.Unlock()
	select {
	case e.wake <- struct{}{}:
	default:
	}
	var j *job
	select {
	case j = <-asked.ready:
	case <-ctx.Done():
	}
	if j == nil {
		return Work{}, ctx.Err()
	}
	if err := emit(""); err != nil {
		return Work{}, err
	}
	var first time.Time
	made := 0
	for number := range j.events {
		if made = number; made == 1 {
			first = time.Now()
		}
		if err := emit(fmt.Sprintf("w%d ", made)); err != nil {
			return Work{}, err
		}
	}
	if made < j.output {
		return Work{}, ctx.Err()
	}
	return Work{Prompt: j.prompt, Cached: j.cached, Output: made, PromptTime: first.Sub(j.began), GenerationTime: time.Since(first)}, nil
}

func (e *Engine) chat(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Messages []Message `json:"messages"`
		Output   int       `json:"max_tokens"`
		Stream   bool      `json:"stream"`
		Slot     *int      `json:"id_slot"`
	}
	refuse := func(reason string) {
		w.WriteHeader(http.StatusBadRequest)
		json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"code": http.StatusBadRequest, "message": reason}})
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 8<<20)).Decode(&body); err != nil || !body.Stream {
		refuse("a pretend engine needs JSON and stream")
		return
	}
	send := func(event map[string]any) error {
		encoded, err := json.Marshal(event)
		if err != nil {
			return err
		}
		if _, err := fmt.Fprintf(w, "data: %s\n\n", encoded); err != nil {
			return err
		}
		return http.NewResponseController(w).Flush()
	}
	chunk := func(delta map[string]any, finish any) map[string]any {
		return map[string]any{"object": "chat.completion.chunk", "model": e.model, "choices": []any{map[string]any{"index": 0, "delta": delta, "finish_reason": finish}}}
	}
	work, err := e.Answer(r.Context(), body.Messages, body.Output, body.Slot, func(text string) error {
		if text == "" {
			w.Header().Set("Content-Type", "text/event-stream")
			return send(chunk(map[string]any{"role": "assistant", "content": nil}, nil))
		}
		return send(chunk(map[string]any{"content": text}, nil))
	})
	if refusal, refused := errors.AsType[Refusal](err); refused {
		refuse(refusal.Error())
	}
	if err != nil || work.Output == 0 {
		return
	}
	read := work.Prompt - work.Cached
	last := chunk(map[string]any{}, "length")
	last["timings"] = map[string]any{"cache_n": work.Cached, "prompt_n": read, "prompt_ms": milliseconds(work.PromptTime), "prompt_per_second": float64(read) / work.PromptTime.Seconds(),
		"predicted_n": work.Output, "predicted_ms": milliseconds(work.GenerationTime), "predicted_per_second": float64(work.Output) / max(work.GenerationTime.Seconds(), 1e-6)}
	if send(last) != nil {
		return
	}
	if send(map[string]any{"object": "chat.completion.chunk", "model": e.model, "choices": []any{}, "usage": map[string]any{
		"prompt_tokens": work.Prompt, "completion_tokens": work.Output, "total_tokens": work.Prompt + work.Output, "prompt_tokens_details": map[string]any{"cached_tokens": work.Cached}}}) != nil {
		return
	}
	fmt.Fprint(w, "data: [DONE]\n\n")
}
