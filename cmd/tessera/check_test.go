package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

func TestCheckFindsWhatWouldStopACodingTool(t *testing.T) {
	const (
		listed = `{"id":"coder.gguf","sha256":"0123456789abcdef","context_length":32768,"max_output_tokens":4096,"workers":2}`
		done   = "data: [DONE]\n\n"
	)
	events := func(all ...string) string {
		var text strings.Builder
		for _, event := range all {
			fmt.Fprintf(&text, "data: %s\n\n", event)
		}
		return text.String()
	}
	called := events(callEvent(0, "c1", "read_file", `{"pa`), callEvent(0, "", "", `th":"notes.txt"}`), chatEvent(`{}`, "tool_calls"),
		`{"choices":[],"usage":{"prompt_tokens":100,"prompt_tokens_details":{"cached_tokens":80}}}`) + done
	word := regexp.MustCompile(`The code word is (\w+)`)
	honest := func(history string) string {
		return events(chatEvent(`{"content":"It is `+strings.ToUpper(word.FindStringSubmatch(history)[1])+`."}`, "stop"),
			`{"choices":[],"usage":{"prompt_tokens":200,"prompt_tokens_details":{"cached_tokens":150}}}`) + done
	}
	for name, test := range map[string]struct {
		models   string
		first    string
		followUp func(string) string
		args     []string
		want     []string
		fails    bool
	}{
		"everything works":        {want: []string{"ok    coder.gguf is served by 2 workers, file 0123456789ab\n", "ok    one request can hold 32768 tokens", "called a tool with the right arguments", "reused 150 of 200 prompt tokens", "Ready for a coding tool"}},
		"conversations are saved": {models: strings.Replace(listed, `"workers":2`, `"workers":2,"saves_conversations":true`, 1), want: []string{"note  workers keep recent conversations on their disks"}},
		"a small context":         {models: strings.Replace(listed, "32768", "4096", 1), want: []string{"FAIL  one request can hold 4096 tokens and the tool needs 16384, start the worker with --context 16384"}, fails: true},
		"a small context is fine": {models: strings.Replace(listed, "32768", "4096", 1), args: []string{"--context", "4096"}, want: []string{"ok    one request can hold 4096"}},
		"no workers":              {models: " ", want: []string{"no worker serves a model"}, fails: true},
		"another model":           {args: []string{"--model", "other"}, want: []string{"no worker serves other, only coder.gguf"}, fails: true},
		"a choice of models":      {models: listed + "," + strings.Replace(listed, "coder", "chat", 1), want: []string{"choose one with --model: coder.gguf, chat.gguf"}, fails: true},
		"one model of two":        {models: listed + "," + strings.Replace(listed, "coder", "chat", 1), args: []string{"--model", "coder.gguf"}, want: []string{"Ready"}},
		"two files with one name": {models: listed + "," + strings.Replace(listed, "0123", "9999", 1), args: []string{"--model", "coder.gguf"}, want: []string{"different files named coder.gguf"}, fails: true},
		"no tool call":            {first: events(chatEvent(`{"content":"I cannot"}`, "stop")) + done, want: []string{`FAIL  the model answered in text instead of calling a tool (it stopped because of "stop")`}, fails: true},
		"an invented tool":        {first: events(callEvent(0, "c1", "open\x1b[2J", `{"path":"notes.txt"}`)) + done, want: []string{`which does not exist`}, fails: true},
		"damaged arguments":       {first: events(callEvent(0, "c1", "read_file", `{"path":`)) + done, want: []string{"arguments that are not JSON"}, fails: true},
		"the wrong file":          {first: events(callEvent(0, "c1", "read_file", `{"path":"/etc/passwd"}`)) + done, want: []string{`asked for the file "/etc/passwd"`}, fails: true},
		"a cut answer":            {first: events(callEvent(0, "c1", "read_file", `{"path":"notes.txt"}`)), want: []string{"the first request: the answer was cut off"}, fails: true},
		"an error in the stream":  {first: events(`{"error":{"message":"the answer \u001b[2Jwas interrupted"}}`), want: []string{"the first request: the answer [2Jwas interrupted"}, fails: true},
		"an ignored result":       {followUp: func(string) string { return events(chatEvent(`{"content":"I do not know"}`, "stop")) + done }, want: []string{"did not use what the tool returned"}, fails: true},
		"pieces out of order":     {first: events(callEvent(5, "c1", "read_file", `{}`)) + done, want: []string{"tool call 5 arrived out of order"}, fails: true},
		"a wrong key":             {args: []string{"--api-key-file", "WRONG"}, want: []string{"FAIL  a valid API key is required"}, fails: true},
	} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer key" {
					w.WriteHeader(http.StatusUnauthorized)
					fmt.Fprint(w, `{"error":{"message":"a valid API key is required"}}`)
					return
				}
				if r.URL.Path == "/v1/models" {
					models := test.models
					if models == "" {
						models = listed
					}
					fmt.Fprintf(w, `{"data":[%s]}`, models)
					return
				}
				var body struct {
					Messages []json.RawMessage `json:"messages"`
					Tools    []any             `json:"tools"`
				}
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil || len(body.Tools) != 1 {
					t.Errorf("got %v with %d tools", err, len(body.Tools))
				}
				if len(body.Messages) == 1 {
					if test.first != "" {
						fmt.Fprint(w, test.first)
					} else {
						fmt.Fprint(w, called)
					}
					return
				}
				if len(body.Messages) != 3 || !strings.Contains(string(body.Messages[1]), `"id":"c1"`) || !strings.Contains(string(body.Messages[1]), `{\"path\":\"notes.txt\"}`) || !strings.Contains(string(body.Messages[2]), `"tool_call_id":"c1"`) {
					t.Errorf("the follow-up held %s", body.Messages)
				}
				answer := honest
				if test.followUp != nil {
					answer = test.followUp
				}
				fmt.Fprint(w, answer(string(body.Messages[2])))
			}))
			defer server.Close()
			directory := t.TempDir()
			for file, key := range map[string]string{"key": "key\n", "wrong": "nope"} {
				if err := os.WriteFile(filepath.Join(directory, file), []byte(key), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			args := []string{"check", "--api", server.URL + "/", "--api-key-file", filepath.Join(directory, "key")}
			for _, argument := range test.args {
				args = append(args, strings.Replace(argument, "WRONG", filepath.Join(directory, "wrong"), 1))
			}
			var stdout, stderr bytes.Buffer
			code := execute(t.Context(), args, &stdout, &stderr)
			if (code != 0) != test.fails {
				t.Fatalf("exit %d: %s%s", code, &stdout, &stderr)
			}
			for _, want := range test.want {
				if !strings.Contains(stdout.String(), want) {
					t.Errorf("missing %q in:\n%s", want, &stdout)
				}
			}
			if test.fails && strings.Contains(stdout.String(), "Ready") || strings.Contains(stdout.String(), "\x1b") {
				t.Errorf("got:\n%s", &stdout)
			}
		})
	}
}

func TestCheckPrintsUsableOpenCodeSettings(t *testing.T) {
	var text bytes.Buffer
	if err := printOpenCode(&text, "http://127.0.0.1:7421", servedModel{ID: "coder.gguf", Context: 6000, MaxOutputTokens: 4096}); err != nil {
		t.Fatal(err)
	}
	var settings struct {
		Model    string `json:"model"`
		Provider map[string]struct {
			Options map[string]string `json:"options"`
			Models  map[string]struct {
				Limit map[string]int `json:"limit"`
			} `json:"models"`
		} `json:"provider"`
	}
	if err := json.Unmarshal(text.Bytes()[bytes.IndexByte(text.Bytes(), '{'):], &settings); err != nil {
		t.Fatalf("%v: %s", err, &text)
	}
	provider := settings.Provider["tessera"]
	limit := provider.Models["coder.gguf"].Limit
	if settings.Model != "tessera/coder.gguf" || provider.Options["baseURL"] != "http://127.0.0.1:7421/v1" || provider.Options["apiKey"] != "{env:TESSERA_API_KEY}" || limit["context"] != 6000 || limit["output"] != 3000 {
		t.Fatalf("got %s", &text)
	}
}

func TestCheckRefusesBadAddresses(t *testing.T) {
	t.Setenv("TESSERA_API_KEY", "key")
	for _, api := range []string{"127.0.0.1:7421", "file:///etc/passwd", "http://"} {
		var output bytes.Buffer
		if code := execute(t.Context(), []string{"check", "--api", api}, &output, &output); code != 1 || !strings.Contains(output.String(), "--api must be a URL") {
			t.Errorf("%s: exit %d, %s", api, code, &output)
		}
	}
	var output bytes.Buffer
	if code := execute(t.Context(), []string{"check", "--api", "http://127.0.0.1:1"}, &output, &output); code != 1 || !strings.Contains(output.String(), "cannot reach http://127.0.0.1:1") {
		t.Errorf("exit %d, %s", code, &output)
	}
}
