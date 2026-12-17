package main

import (
	"bytes"
	"cmp"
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

func TestCheckCodexUsesTheResponsesAPI(t *testing.T) {
	const listed = `{"id":"coder.gguf","sha256":"0123456789abcdef","context_length":32768,"max_output_tokens":4096,"workers":1}`
	sse := func(all ...string) string {
		var text strings.Builder
		for _, event := range all {
			var named struct{ Type string }
			json.Unmarshal([]byte(event), &named)
			fmt.Fprintf(&text, "event: %s\ndata: %s\n\n", named.Type, event)
		}
		return text.String()
	}
	chatCall := fmt.Sprintf("data: %s\n\ndata: [DONE]\n\n", callEvent(0, "c1", "read_file", `{"path":"notes.txt"}`))
	word := regexp.MustCompile(`The code word is (\w+)`)
	call := `{"type":"response.output_item.done","item":{"id":"fc_1","type":"function_call","call_id":"call_1","name":"read_file","arguments":"{\"path\":\"notes.txt\"}","status":"completed"}}`
	thought := `{"type":"response.output_item.done","item":{"id":"rs_1","type":"reasoning","summary":[],"content":[{"type":"reasoning_text","text":"read it"}]}}`
	completed := `{"type":"response.completed","response":{"status":"completed","usage":{"input_tokens":300,"input_tokens_details":{"cached_tokens":280}}}}`
	for name, test := range map[string]struct {
		models    string
		responses func(input []json.RawMessage) (int, string)
		want      []string
		fails     bool
		catalog   bool
	}{
		"everything works": {
			responses: func(input []json.RawMessage) (int, string) {
				if len(input) == 1 {
					return 200, sse(`{"type":"response.created","response":{}}`, `{"type":"response.function_call_arguments.delta","delta":"{"}`, thought, call, completed)
				}
				if len(input) != 4 || !strings.Contains(string(input[1]), `"type":"reasoning"`) || !strings.Contains(string(input[2]), `"call_id":"call_1"`) || !strings.Contains(string(input[3]), `"type":"function_call_output"`) {
					t.Errorf("the follow-up held %s", input)
				}
				found := word.FindStringSubmatch(string(input[3]))
				return 200, sse(`{"type":"response.output_text.delta","delta":"It is `+found[1]+`"}`, completed)
			},
			want: []string{"ok    one request can hold 32768 tokens", "the Responses API answered", "a tool call and its result made a full trip", "reused 280 of 300", `wire_api = "responses"`},
		},
		"an engine without the Responses API": {
			responses: func([]json.RawMessage) (int, string) {
				return 501, `{"error":{"type":"unsupported_error","message":"no connected worker's engine answers this API, update llama.cpp on the workers"}}`
			},
			want: []string{"the first Responses request: no connected worker's engine answers this API, update llama.cpp"}, fails: true,
		},
		"a result the model ignores": {
			responses: func(input []json.RawMessage) (int, string) {
				if len(input) == 1 {
					return 200, sse(call, completed)
				}
				return 200, sse(`{"type":"response.output_text.delta","delta":"no idea"}`, completed)
			},
			want: []string{"through the Responses API the model did not use what the tool returned"}, fails: true,
		},
		"a failed response": {
			responses: func([]json.RawMessage) (int, string) {
				return 200, sse(`{"type":"response.failed","response":{"status":"failed","error":{"message":"the answer was interrupted after it started"}}}`)
			},
			want: []string{"the first Responses request: the answer was interrupted"}, fails: true,
		},
		"a catalog for Codex": {
			responses: func(input []json.RawMessage) (int, string) {
				if len(input) == 1 {
					return 200, sse(call, completed)
				}
				return 200, sse(`{"type":"response.output_text.delta","delta":"It is `+word.FindStringSubmatch(string(input[len(input)-1]))[1]+`"}`, completed)
			},
			catalog: true, want: []string{"offers its apply_patch edit tool", "model_catalog_json = "},
		},
		"a context too small for Codex": {
			models: strings.Replace(listed, "32768", "16384", 1), want: []string{"the tool needs 24576"}, fails: true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v1/models":
					fmt.Fprintf(w, `{"data":[%s]}`, cmp.Or(test.models, listed))
				case "/v1/chat/completions":
					var body struct{ Messages []any }
					json.NewDecoder(r.Body).Decode(&body)
					if len(body.Messages) == 1 {
						fmt.Fprint(w, chatCall)
						return
					}
					fmt.Fprintf(w, "data: %s\n\ndata: [DONE]\n\n", chatEvent(`{"content":"`+word.FindStringSubmatch(fmt.Sprint(body.Messages))[1]+`"}`, "stop"))
				case "/v1/responses":
					var body struct {
						Input []json.RawMessage `json:"input"`
						Tools []struct {
							Type, Name string
						} `json:"tools"`
					}
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil || len(body.Tools) != 1 || body.Tools[0].Type != "function" || body.Tools[0].Name != "read_file" {
						t.Errorf("got %v with tools %v", err, body.Tools)
					}
					status, reply := test.responses(body.Input)
					w.WriteHeader(status)
					fmt.Fprint(w, reply)
				}
			}))
			defer server.Close()
			key := filepath.Join(t.TempDir(), "key")
			if err := os.WriteFile(key, []byte("key"), 0o600); err != nil {
				t.Fatal(err)
			}
			var stdout, stderr bytes.Buffer
			args := []string{"check", "--codex", "--api", server.URL, "--api-key-file", key}
			if test.catalog {
				args = append(args[:1:1], args[2:]...)
				args = append(args, "--codex-catalog", filepath.Join(t.TempDir(), "catalog.json"), "--codex-binary", writeFakeCodex(t))
			}
			code := execute(t.Context(), args, &stdout, &stderr)
			if (code != 0) != test.fails {
				t.Fatalf("exit %d: %s%s", code, &stdout, &stderr)
			}
			for _, want := range test.want {
				if !strings.Contains(stdout.String(), want) {
					t.Errorf("missing %q in:\n%s", want, &stdout)
				}
			}
			if !test.fails && !strings.Contains(stdout.String(), `base_url = "`+server.URL+`/v1"`) {
				t.Errorf("the settings do not name the API:\n%s", &stdout)
			}
		})
	}
}
