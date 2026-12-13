package engine

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func respondWith(t *testing.T, status int, body string) *Client {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		io.WriteString(w, body)
	}))
	t.Cleanup(server.Close)
	return newClient(server.URL, "key")
}

func TestChatSeparatesTokensFromChunks(t *testing.T) {
	client := respondWith(t, http.StatusOK, strings.Join([]string{
		`data: {"choices":[{"delta":{"role":"assistant","content":null}}]}`,
		`: keepalive`,
		`data: {"choices":[{"delta":{"content":"héllo"}}]}`,
		`data: {"choices":[{"delta":{"content":" 世界"}}]}`,
		`data: {"choices":[],"timings":{"cache_n":4,"prompt_n":6,"predicted_n":7,"predicted_ms":60,"predicted_per_second":100}}`,
		`data: [DONE]`, ``,
	}, "\n\n"))
	var text strings.Builder
	result, err := client.Chat(t.Context(), ChatRequest{}, func(chunk string) error {
		text.WriteString(chunk)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if text.String() != "héllo 世界" || result.TextChunks != 2 {
		t.Fatalf("got %q in %d chunks", text.String(), result.TextChunks)
	}
	if result.Timings.GeneratedTokens != 7 || result.Timings.CachedPromptTokens != 4 || result.Timings.ProcessedPromptTokens != 6 {
		t.Fatalf("unexpected timings: %+v", result.Timings)
	}
}

func TestStreamFailures(t *testing.T) {
	for name, test := range map[string]struct {
		status     int
		body       string
		incomplete bool
		engineCode int
	}{
		"dropped connection": {http.StatusOK, "data: {\"content\":\"a\"}\n\n", true, 0},
		"oversized event":    {http.StatusOK, "data: " + strings.Repeat("x", maxEventBytes+1), true, 0},
		"error event":        {http.StatusOK, "data: {\"error\":{\"code\":500,\"message\":\"decode failed\"}}\n\n", false, 500},
		"rejected request":   {http.StatusBadRequest, `{"error":{"code":400,"message":"too long"}}`, false, 400},
		"invalid event":      {http.StatusOK, "data: {\n\n", false, 0},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := respondWith(t, test.status, test.body).Complete(t.Context(), CompletionRequest{}, func(string) error { return nil })
			if err == nil {
				t.Fatal("failure was reported as success")
			}
			if errors.Is(err, ErrIncompleteStream) != test.incomplete {
				t.Fatalf("unexpected classification: %v", err)
			}
			if failure, ok := errors.AsType[*StatusError](err); ok != (test.engineCode != 0) || ok && failure.Status != test.engineCode {
				t.Fatalf("unexpected engine status: %v", err)
			}
		})
	}
}

func TestDeliveryFailureStopsStream(t *testing.T) {
	client := respondWith(t, http.StatusOK, "data: {\"content\":\"a\"}\n\ndata: {\"content\":\"b\",\"stop\":true}\n\n")
	closed := errors.New("reader closed")
	result, err := client.Complete(t.Context(), CompletionRequest{}, func(string) error { return closed })
	if !errors.Is(err, closed) || result.TextChunks != 1 {
		t.Fatalf("got %v after %d chunks", err, result.TextChunks)
	}
}
