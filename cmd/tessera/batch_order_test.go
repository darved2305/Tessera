package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
)

func TestBatchSendsADocumentsQuestionsTogether(t *testing.T) {
	var lines strings.Builder
	for i, document := range []string{"alpha", "beta", "alpha", "beta"} {
		body, _ := json.Marshal(map[string]any{"model": "m", "messages": []any{map[string]any{"role": "user", "content": strings.Repeat(document+" ", 1500) + fmt.Sprint(i)}}})
		fmt.Fprintf(&lines, `{"custom_id":"q%d","method":"POST","url":"/v1/chat/completions","body":%s}`+"\n", i, body)
	}
	directory := t.TempDir()
	input, key := filepath.Join(directory, "in.jsonl"), filepath.Join(directory, "key")
	os.WriteFile(input, []byte(lines.String()), 0o600)
	os.WriteFile(key, []byte("key"), 0o600)
	for setting, want := range map[string][]string{"1024": {"q0", "q2", "q1", "q3"}, "0": {"q0", "q1", "q2", "q3"}} {
		var mu sync.Mutex
		var order []string
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var body struct {
				Messages []struct{ Content string } `json:"messages"`
			}
			json.NewDecoder(r.Body).Decode(&body)
			content := body.Messages[0].Content
			mu.Lock()
			order = append(order, "q"+content[len(content)-1:])
			mu.Unlock()
			w.Write([]byte(`{"choices":[{"message":{"content":"ok"}}]}`))
		}))
		var stdout, stderr bytes.Buffer
		code := execute(t.Context(), []string{"batch", "--input", input, "--output", filepath.Join(t.TempDir(), "out.jsonl"),
			"--api", server.URL, "--api-key-file", key, "--concurrency", "1", "--group-min-shared", setting}, &stdout, &stderr)
		server.Close()
		if code != 0 || !slices.Equal(order, want) {
			t.Fatalf("--group-min-shared %s: exit %d, sent %v, want %v: %s", setting, code, order, want, stderr.String())
		}
	}
}
