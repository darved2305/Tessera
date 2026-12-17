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
	"time"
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

func TestBatchUsesTheQueueLimitSetting(t *testing.T) {
	var lines strings.Builder
	for i := range 200 {
		fmt.Fprintf(&lines, `{"custom_id":"q%d","method":"POST","url":"/v1/chat/completions","body":{"model":"m","messages":[{"role":"user","content":"%d"}]}}`+"\n", i, i)
	}
	directory := t.TempDir()
	input, key, settings := filepath.Join(directory, "in.jsonl"), filepath.Join(directory, "key"), filepath.Join(directory, "config.json")
	os.WriteFile(input, []byte(lines.String()), 0o600)
	os.WriteFile(key, []byte("key"), 0o600)
	os.WriteFile(settings, []byte(`{"batch":{"queue_limit_ms":5}}`), 0o600)
	slots := make(chan struct{}, 2)
	var mu sync.Mutex
	inFlight, peak, arrivals := 0, 0, 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		inFlight++
		if arrivals++; arrivals > 100 {
			peak = max(peak, inFlight)
		}
		mu.Unlock()
		arrived := time.Now()
		slots <- struct{}{}
		waited := time.Since(arrived)
		time.Sleep(10 * time.Millisecond)
		<-slots
		mu.Lock()
		inFlight--
		mu.Unlock()
		w.Header().Set("Tessera-Queued-Ms", fmt.Sprint(waited.Milliseconds()))
		w.Write([]byte(`{"choices":[{"message":{"content":"ok"}}]}`))
	}))
	defer server.Close()
	var stdout, stderr bytes.Buffer
	code := execute(t.Context(), []string{"batch", "--config", settings, "--input", input, "--output", filepath.Join(directory, "out.jsonl"),
		"--api", server.URL, "--api-key-file", key}, &stdout, &stderr)
	if code != 0 || peak > 5 {
		t.Fatalf("exit %d, %d in flight for 2 slots in the second half: %s", code, peak, stderr.String())
	}
}
