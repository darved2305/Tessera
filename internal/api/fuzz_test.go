package api

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/darved2305/Tessera/internal/coordinator"
	"github.com/darved2305/Tessera/internal/prefix"
)

func FuzzRequests(f *testing.F) {
	for _, body := range []string{
		question + `}`,
		question + `,"tools":[{}],"stream":true}`,
		`{"model":"m","max_tokens":1e3,"messages":[{"role":"user","content":[{"type":"text","text":"x","cache_control":{}}]}]}`,
		`{"model":"m","messages":[null,1,"x"],"stream":"yes"}`,
		`[]`, `null`, `{"messages":{}}`,
	} {
		f.Add(body)
	}
	a := New(Config{RequestTimeout: time.Minute, WriteTimeout: time.Second, MaxOutputTokens: 100, MaxMessages: 10},
		fakeGenerator(func(_ context.Context, request coordinator.Request, _ coordinator.Emit) (coordinator.Answer, error) {
			if request.Model == "" || request.MaxTokens < 1 || request.MaxTokens > 100 {
				f.Errorf("an invalid request was dispatched: %+v", request)
			}
			if request.Body != nil {
				again, err := prefix.DecodeBody(request.EncodedBody)
				if err != nil {
					f.Errorf("worker cannot read the body: %v", err)
				}
				here, there := prefix.OfBody(request.Body), prefix.OfBody(again)
				if len(here) != len(there) || len(here) > 0 && here[len(here)-1] != there[len(there)-1] {
					f.Error("coordinator and worker disagree about the conversation")
				}
			}
			return coordinator.Answer{}, coordinator.ErrNoWorker
		}), func(string) bool { return true }, slog.New(slog.DiscardHandler))
	handler := a.Handler()
	f.Fuzz(func(t *testing.T, body string) {
		for _, path := range []string{"/v1/chat/completions", "/v1/messages", "/v1/messages/count_tokens"} {
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(body)))
			if response.Code < 400 || response.Code >= 500 && response.Code != 503 {
				t.Fatalf("%s returned %d for %q", path, response.Code, body)
			}
		}
	})
}
