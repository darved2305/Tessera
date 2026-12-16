package api

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
	"github.com/darved2305/Tessera/internal/coordinator"
)

type fakeGenerator func(ctx context.Context, request coordinator.Request, emit coordinator.Emit) (coordinator.Answer, error)

func (f fakeGenerator) Generate(ctx context.Context, request coordinator.Request, emit coordinator.Emit) (coordinator.Answer, error) {
	return f(ctx, request, emit)
}

func (fakeGenerator) Models() []coordinator.ServedModel {
	return []coordinator.ServedModel{{Name: "m", SHA256: "d", Context: 4096, Workers: 2, SavesConversations: true}}
}

func hello(_ context.Context, request coordinator.Request, emit coordinator.Emit) (coordinator.Answer, error) {
	answer := coordinator.Answer{Worker: "mac", Model: "d", Attempts: 2, Queued: 1500 * time.Millisecond, Predicted: 250 * time.Millisecond, Finished: &tesserav1.Finished{FinishReason: "stop", PromptTokens: 3, GeneratedTokens: 2}}
	if !request.Stream {
		answer.Text = "héllo 世界"
		return answer, nil
	}
	for _, text := range []string{"héllo", " 世界"} {
		if err := emit("mac", 2, &tesserav1.Output{Text: text}); err != nil {
			return answer, err
		}
	}
	return answer, nil
}

func start(t *testing.T, generate fakeGenerator) *httptest.Server {
	t.Helper()
	a := New(Config{RequestTimeout: time.Minute, WriteTimeout: 500 * time.Millisecond, MaxOutputTokens: 100, MaxMessages: 1000}, generate,
		func(header string) bool { return header == "Bearer key" }, slog.New(slog.DiscardHandler))
	server := httptest.NewServer(a.Handler())
	t.Cleanup(server.Close)
	return server
}

func post(t *testing.T, server *httptest.Server, body string, headers ...string) (*http.Response, string) {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+"/v1/chat/completions", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer key")
	for i := 0; i < len(headers); i += 2 {
		request.Header.Set(headers[i], headers[i+1])
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	content, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	return response, string(content)
}

const question = `{"model":"m","messages":[{"role":"user","content":"hi"}]`

func TestModelsAreDescribed(t *testing.T) {
	server := start(t, hello)
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+"/v1/models", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer key")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	content, err := io.ReadAll(response.Body)
	want := `{"data":[{"id":"m","object":"model","sha256":"d","context_length":4096,"max_output_tokens":100,"workers":2,"saves_conversations":true}],"object":"list"}`
	if err != nil || strings.TrimSpace(string(content)) != want {
		t.Fatalf("got %s, %v", content, err)
	}
}

func TestCompleteAnswer(t *testing.T) {
	response, content := post(t, start(t, hello), question+`}`)
	var body struct {
		Object  string `json:"object"`
		Choices []struct {
			Message      struct{ Role, Content string } `json:"message"`
			FinishReason string                         `json:"finish_reason"`
		} `json:"choices"`
		Usage struct {
			Total int `json:"total_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal([]byte(content), &body); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != 200 || body.Object != "chat.completion" || body.Choices[0].Message.Content != "héllo 世界" ||
		body.Choices[0].FinishReason != "stop" || body.Usage.Total != 5 {
		t.Fatalf("unexpected answer: %s", content)
	}
	if response.Header.Get("Tessera-Worker") != "mac" || response.Header.Get("Tessera-Attempts") != "2" ||
		response.Header.Get("Tessera-Queued-Ms") != "1500" || response.Header.Get("Tessera-Predicted-Ms") != "250" ||
		response.Header.Get("Tessera-Model-Sha256") != "d" {
		t.Fatalf("unexpected headers: %v", response.Header)
	}
}

func readEvents(t *testing.T, content string) (text string, events []map[string]any, done bool) {
	t.Helper()
	lines := bufio.NewScanner(strings.NewReader(content))
	for lines.Scan() {
		data, ok := strings.CutPrefix(lines.Text(), "data: ")
		if !ok {
			continue
		}
		if data == "[DONE]" {
			done = true
			continue
		}
		var event map[string]any
		if err := json.Unmarshal([]byte(data), &event); err != nil {
			t.Fatal(err)
		}
		events = append(events, event)
		if choices, _ := event["choices"].([]any); len(choices) > 0 {
			piece, _ := choices[0].(map[string]any)["delta"].(map[string]any)["content"].(string)
			text += piece
		}
	}
	return text, events, done
}

func TestStreamedAnswer(t *testing.T) {
	response, content := post(t, start(t, hello), question+`,"stream":true,"stream_options":{"include_usage":true}}`)
	text, events, done := readEvents(t, content)
	if text != "héllo 世界" || !done || response.Header.Get("Content-Type") != "text/event-stream" || response.Header.Get("Tessera-Worker") != "mac" {
		t.Fatalf("unexpected stream: %s", content)
	}
	if usage, _ := events[len(events)-1]["usage"].(map[string]any); usage["completion_tokens"] != 2.0 {
		t.Fatalf("usage is missing: %s", content)
	}
}

func TestInterruptedStreamIsNotMarkedDone(t *testing.T) {
	server := start(t, func(_ context.Context, _ coordinator.Request, emit coordinator.Emit) (coordinator.Answer, error) {
		emit("mac", 1, &tesserav1.Output{Text: "partial"})
		return coordinator.Answer{}, fmt.Errorf("%w: private detail", coordinator.ErrInterrupted)
	})
	_, content := post(t, server, question+`,"stream":true}`)
	text, events, done := readEvents(t, content)
	if text != "partial" || done || events[len(events)-1]["error"] == nil || strings.Contains(content, "private detail") || strings.Contains(content, `"stop"`) {
		t.Fatalf("an interrupted stream looks complete: %s", content)
	}
}

func TestErrorStatuses(t *testing.T) {
	for cause, want := range map[error]int{
		coordinator.ErrNoWorker:       503,
		coordinator.ErrQueueFull:      429,
		coordinator.ErrQueueTimeout:   503,
		coordinator.ErrInvalidRequest: 422,
		coordinator.ErrAmbiguousModel: 409,
		coordinator.ErrAttemptFailed:  502,
		context.DeadlineExceeded:      504,
		io.ErrUnexpectedEOF:           500,
	} {
		server := start(t, func(context.Context, coordinator.Request, coordinator.Emit) (coordinator.Answer, error) {
			return coordinator.Answer{}, fmt.Errorf("wrapped: %w", cause)
		})
		response, content := post(t, server, question+`,"stream":true}`)
		if response.StatusCode != want || !strings.Contains(content, `"error"`) || strings.Contains(content, "unexpected EOF") {
			t.Errorf("%v: got %d %s", cause, response.StatusCode, content)
		}
	}
}

func TestInvalidRequestsNeverReachAWorker(t *testing.T) {
	server := start(t, func(context.Context, coordinator.Request, coordinator.Emit) (coordinator.Answer, error) {
		t.Error("an invalid request was dispatched")
		return coordinator.Answer{}, io.EOF
	})
	for name, test := range map[string]struct {
		body string
		want int
	}{
		"empty":              {``, 400},
		"not JSON":           {`hello`, 400},
		"trailing data":      {question + `} {}`, 400},
		"no model":           {`{"messages":[{"role":"user","content":"hi"}]}`, 400},
		"no messages":        {`{"model":"m","messages":[]}`, 400},
		"two choices":        {question + `,"n":2}`, 400},
		"zero tokens":        {question + `,"max_tokens":0}`, 400},
		"unknown tool field": {question + `,"tools":[],"audio":{}}`, 400},
		"bad temperature":    {question + `,"temperature":3}`, 400},
		"too large":          {`{"model":"` + strings.Repeat("x", tesserav1.MaxPromptBytes) + `"}`, 413},
		"unknown field":      {question + `,"logprobs":true}`, 400},
		"unknown with tools": {question + `,"tools":[],"logprobs":true}`, 400},
		"nested content":     {`{"model":"m","messages":[{"role":"user","content":` + strings.Repeat("[", 5000) + strings.Repeat("]", 5000) + `}]}`, 400},
		"deeply nested":      {strings.Repeat(`[`, 100_000), 400},
	} {
		t.Run(name, func(t *testing.T) {
			if response, content := post(t, server, test.body); response.StatusCode != test.want {
				t.Fatalf("got %d %.200s", response.StatusCode, content)
			}
		})
	}
	for _, value := range []string{"0", "-5", "soon", "99999999999999999999"} {
		if response, _ := post(t, server, question+`}`, "Tessera-Deadline-Ms", value); response.StatusCode != 400 {
			t.Errorf("deadline %q returned %d", value, response.StatusCode)
		}
	}
}

func TestKeyIsRequired(t *testing.T) {
	server := start(t, hello)
	for _, header := range []string{"", "key", "Bearer ", "Bearer wrong"} {
		if response, _ := post(t, server, question+`}`, "Authorization", header); response.StatusCode != 401 {
			t.Errorf("header %q returned %d", header, response.StatusCode)
		}
	}
	for path, want := range map[string]int{"/healthz": 200, "/v1/models": 401} {
		response, err := http.Get(server.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		response.Body.Close()
		if response.StatusCode != want {
			t.Errorf("%s returned %d", path, response.StatusCode)
		}
	}
}

func TestDeadlineHeaderOnlyTightens(t *testing.T) {
	remaining := make(chan time.Duration, 1)
	server := start(t, func(ctx context.Context, request coordinator.Request, emit coordinator.Emit) (coordinator.Answer, error) {
		deadline, _ := ctx.Deadline()
		remaining <- time.Until(deadline)
		return hello(ctx, request, emit)
	})
	for value, limit := range map[string]time.Duration{"2000": 2 * time.Second, "9000000000000000000": time.Minute, "": time.Minute} {
		headers := []string{}
		if value != "" {
			headers = []string{"Tessera-Deadline-Ms", value}
		}
		post(t, server, question+`}`, headers...)
		if got := <-remaining; got > limit || got < limit-time.Second {
			t.Errorf("deadline %q left %v", value, got)
		}
	}
}

func TestClientThatStopsReadingIsCancelled(t *testing.T) {
	finished := make(chan error, 1)
	server := start(t, func(_ context.Context, _ coordinator.Request, emit coordinator.Emit) (coordinator.Answer, error) {
		for {
			if err := emit("mac", 1, &tesserav1.Output{Text: strings.Repeat("x", 64<<10)}); err != nil {
				finished <- err
				return coordinator.Answer{}, err
			}
		}
	})
	conn, err := net.Dial("tcp", server.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	body := question + `,"stream":true}`
	fmt.Fprintf(conn, "POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer key\r\nContent-Length: %d\r\n\r\n%s", len(body), body)
	select {
	case <-finished:
	case <-time.After(10 * time.Second):
		t.Fatal("a client that never reads held its request open")
	}
}

func TestReasoningIsSeparateFromTheAnswer(t *testing.T) {
	server := start(t, func(_ context.Context, request coordinator.Request, emit coordinator.Emit) (coordinator.Answer, error) {
		answer := coordinator.Answer{Text: "42", Reasoning: "let me think", Finished: &tesserav1.Finished{FinishReason: "stop"}}
		if request.Stream {
			emit("mac", 1, &tesserav1.Output{Reasoning: answer.Reasoning})
			emit("mac", 1, &tesserav1.Output{Text: answer.Text})
		}
		return answer, nil
	})
	_, streamed := post(t, server, question+`,"stream":true}`)
	if text, _, done := readEvents(t, streamed); text != "42" || !done || !strings.Contains(streamed, `"reasoning_content":"let me think"`) {
		t.Fatalf("unexpected stream: %s", streamed)
	}
	if _, whole := post(t, server, question+`}`); !strings.Contains(whole, `"content":"42"`) || !strings.Contains(whole, `"reasoning_content":"let me think"`) {
		t.Fatalf("unexpected answer: %s", whole)
	}
}

func TestCodingToolStreamHidesEngineDetails(t *testing.T) {
	events := []string{
		`{"type":"message_start","message":{"id":"m1","role":"assistant","model":"/private/path/model.gguf","content":[]}}`,
		`{"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"t1","name":"read"}}`,
		`{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"path\":\"a.go\"}"}}`,
		`{"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":7},"timings":{"prompt_ms":1}}`,
		`{"type":"message_stop"}`,
	}
	var received coordinator.Request
	server := start(t, func(_ context.Context, request coordinator.Request, emit coordinator.Emit) (coordinator.Answer, error) {
		received = request
		for _, event := range events {
			if err := emit("mac", 1, &tesserav1.Output{Event: []byte(event)}); err != nil {
				return coordinator.Answer{}, err
			}
		}
		return coordinator.Answer{Worker: "mac", Attempts: 1}, nil
	})
	body := `{"model":"m","max_tokens":32000,"stream":true,"system":[{"type":"text","text":"rules"}],"tools":[{"name":"read","input_schema":{}}],` +
		`"metadata":{"user_id":"secret"},"context_management":{},"messages":[{"role":"user","content":[{"type":"text","text":"fix it"}]}]}`
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+"/v1/messages?beta=true", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("X-Api-Key", "key")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	content, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	text := string(content)
	if response.StatusCode != 200 || strings.Contains(text, "/private/path") || strings.Contains(text, "timings") || strings.Contains(text, "[DONE]") {
		t.Fatalf("got %d: %s", response.StatusCode, text)
	}
	for _, want := range []string{"event: message_start\ndata: ", `"model":"m"`, "event: content_block_delta\n", `"partial_json":"{\"path\":\"a.go\"}"`, "event: message_stop\n"} {
		if !strings.Contains(text, want) {
			t.Errorf("stream is missing %q: %s", want, text)
		}
	}
	encoded := string(received.EncodedBody)
	if received.MaxTokens != 100 || received.API != tesserav1.API_API_MESSAGES || strings.Contains(encoded, "secret") || !strings.Contains(encoded, `"tools"`) || !strings.Contains(encoded, `"max_tokens":100`) {
		t.Fatalf("unexpected request %+v with body %s", received, encoded)
	}
}

func TestToolsOnChatEndpoint(t *testing.T) {
	server := start(t, func(_ context.Context, request coordinator.Request, emit coordinator.Emit) (coordinator.Answer, error) {
		if request.API != tesserav1.API_API_CHAT || request.Body["tools"] == nil {
			t.Errorf("tools were not passed through: %+v", request)
		}
		event := []byte(`{"object":"chat.completion","model":"/private/x","choices":[{"message":{"tool_calls":[{"id":"1"}]},"finish_reason":"tool_calls"}]}`)
		if request.Stream {
			return coordinator.Answer{}, emit("mac", 1, &tesserav1.Output{Event: event})
		}
		return coordinator.Answer{Event: event, Worker: "mac", Attempts: 1}, nil
	})
	tools := question + `,"tools":[{"type":"function","function":{"name":"f"}}]`
	if response, content := post(t, server, tools+`}`); response.StatusCode != 200 || !strings.Contains(content, "tool_calls") || strings.Contains(content, "/private") {
		t.Fatalf("got %d %s", response.StatusCode, content)
	}
	if _, content := post(t, server, tools+`,"stream":true}`); !strings.HasSuffix(content, "data: [DONE]\n\n") || strings.Contains(content, "event:") {
		t.Fatalf("got %s", content)
	}
}

func TestCodingToolErrorsUseItsFormat(t *testing.T) {
	for cause, want := range map[error]string{
		coordinator.ErrNoWorker:       "503 overloaded_error",
		coordinator.ErrQueueFull:      "429 rate_limit_error",
		coordinator.ErrInvalidRequest: "422 invalid_request_error",
		coordinator.ErrAttemptFailed:  "502 api_error",
	} {
		server := start(t, func(context.Context, coordinator.Request, coordinator.Emit) (coordinator.Answer, error) {
			return coordinator.Answer{}, cause
		})
		request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+"/v1/messages", strings.NewReader(question+`,"max_tokens":5}`))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Authorization", "Bearer key")
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		var body struct {
			Type  string `json:"type"`
			Error struct {
				Type string `json:"type"`
			} `json:"error"`
		}
		err = json.NewDecoder(response.Body).Decode(&body)
		response.Body.Close()
		if got := fmt.Sprint(response.StatusCode, " ", body.Error.Type); err != nil || body.Type != "error" || got != want {
			t.Errorf("%v: got %q, %v, want %q", cause, got, err, want)
		}
	}
}

func TestPriorityHeader(t *testing.T) {
	var seen []bool
	server := start(t, func(_ context.Context, request coordinator.Request, _ coordinator.Emit) (coordinator.Answer, error) {
		seen = append(seen, request.Background)
		return coordinator.Answer{Text: "ok", Finished: &tesserav1.Finished{}}, nil
	})
	for _, value := range []string{"", "normal", "background", "urgent"} {
		for _, body := range []string{`{"model":"m","messages":[{"role":"user","content":"hi"}]}`, `{"model":"m","messages":[{"role":"user","content":"hi"}],"tools":[]}`} {
			seen = nil
			request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+"/v1/chat/completions", strings.NewReader(body))
			if err != nil {
				t.Fatal(err)
			}
			request.Header.Set("Authorization", "Bearer key")
			request.Header.Set("Tessera-Priority", value)
			response, err := http.DefaultClient.Do(request)
			if err != nil {
				t.Fatal(err)
			}
			response.Body.Close()
			if refused := response.StatusCode == 400; refused != (value == "urgent") || !refused && (len(seen) != 1 || seen[0] != (value == "background")) {
				t.Errorf("%q: got status %d, background %v", value, response.StatusCode, seen)
			}
		}
	}
}

func TestSavedRequestsRunInBackground(t *testing.T) {
	background := false
	handler := New(Config{RequestTimeout: time.Second, WriteTimeout: time.Second, MaxOutputTokens: 10, MaxMessages: 10},
		fakeGenerator(func(_ context.Context, request coordinator.Request, _ coordinator.Emit) (coordinator.Answer, error) {
			background = request.Background
			return coordinator.Answer{Text: "ok", Finished: &tesserav1.Finished{}}, nil
		}), func(string) bool { return true }, slog.New(slog.DiscardHandler))
	if response := handler.Execute(t.Context(), "/v1/chat/completions", []byte(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`)); response.StatusCode != 200 || !background {
		t.Fatalf("got %+v, background %v", response, background)
	}
}
