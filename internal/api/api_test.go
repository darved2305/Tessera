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

func (fakeGenerator) Models() []*tesserav1.Model {
	return []*tesserav1.Model{{Name: "m", Sha256: "d"}}
}

func hello(_ context.Context, request coordinator.Request, emit coordinator.Emit) (coordinator.Answer, error) {
	answer := coordinator.Answer{Worker: "mac", Attempts: 2, Finished: &tesserav1.Finished{FinishReason: "stop", PromptTokens: 3, GeneratedTokens: 2}}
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
	if response.Header.Get("Tessera-Worker") != "mac" || response.Header.Get("Tessera-Attempts") != "2" {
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
		"empty":           {``, 400},
		"not JSON":        {`hello`, 400},
		"trailing data":   {question + `} {}`, 400},
		"no model":        {`{"messages":[{"role":"user","content":"hi"}]}`, 400},
		"no messages":     {`{"model":"m","messages":[]}`, 400},
		"tools":           {question + `,"tools":[]}`, 400},
		"tool role":       {`{"model":"m","messages":[{"role":"tool","content":"x"}]}`, 400},
		"image content":   {`{"model":"m","messages":[{"role":"user","content":[{"type":"image_url"}]}]}`, 400},
		"two choices":     {question + `,"n":2}`, 400},
		"zero tokens":     {question + `,"max_tokens":0}`, 400},
		"too many tokens": {question + `,"max_completion_tokens":101}`, 400},
		"bad temperature": {question + `,"temperature":3}`, 400},
		"too large":       {`{"model":"` + strings.Repeat("x", tesserav1.MaxPromptBytes) + `"}`, 413},
		"deeply nested":   {strings.Repeat(`[`, 100_000), 400},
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
