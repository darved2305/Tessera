package main

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
)

const (
	scriptedEngine  = "TESSERA_TEST_SCRIPTED_ENGINE"
	scriptedContext = 32768
	timings         = `"timings":{"cache_n":0,"prompt_n":9,"prompt_ms":1,"prompt_per_second":9000,"predicted_n":9,"predicted_ms":10,"predicted_per_second":900}`
)

type script struct {
	Status   int      `json:"status"`
	Body     string   `json:"body"`
	Events   []string `json:"events"`
	Hang     bool     `json:"hang"`
	Hangup   bool     `json:"hangup"`
	NoDone   bool     `json:"no_done"`
	Stuck    bool     `json:"stuck"`
	PauseMS  int      `json:"pause_ms"`
	CutFirst int      `json:"cut_first"`
	CutAfter int      `json:"cut_after"`
}

func runScriptedEngine(directory string, args []string) {
	if slices.Contains(args, "--version") {
		fmt.Println("version: scripted")
		os.Exit(0)
	}
	if slices.Contains(args, "--list-devices") {
		os.Exit(0)
	}
	argument := func(name string) string { return args[slices.Index(args, name)+1] }
	mux := http.NewServeMux()
	if wait, err := time.ParseDuration(os.Getenv("SCRIPTED_LOAD_TIME")); err == nil {
		time.Sleep(wait)
	}
	mux.HandleFunc("GET /health", func(http.ResponseWriter, *http.Request) {})
	var working, stuck atomic.Int32
	mux.HandleFunc("GET /slots", func(w http.ResponseWriter, _ *http.Request) {
		json.NewEncoder(w).Encode([]map[string]any{{"is_processing": working.Load()+stuck.Load() > 0}})
	})
	mux.HandleFunc("GET /props", func(w http.ResponseWriter, _ *http.Request) {
		slots, _ := strconv.Atoi(argument("--parallel"))
		json.NewEncoder(w).Encode(map[string]any{"build_info": "scripted", "model_path": argument("--model"), "total_slots": slots,
			"default_generation_settings": map[string]any{"n_ctx": scriptedContext}})
	})
	mux.HandleFunc("POST /apply-template", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		json.NewEncoder(w).Encode(map[string]any{"prompt": string(body)})
	})
	mux.HandleFunc("POST /tokenize", func(w http.ResponseWriter, r *http.Request) {
		var body struct{ Content string }
		json.NewDecoder(r.Body).Decode(&body)
		tokens := make([]int, 0, len(body.Content))
		for _, letter := range []byte(body.Content) {
			tokens = append(tokens, int(letter))
		}
		json.NewEncoder(w).Encode(map[string]any{"tokens": tokens})
	})
	mux.HandleFunc("POST /", func(w http.ResponseWriter, r *http.Request) {
		working.Add(1)
		defer working.Add(-1)
		if _, err := os.Stat(filepath.Join(directory, "no-responses")); err == nil && r.URL.Path == "/v1/responses" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		body, _ := io.ReadAll(r.Body)
		content, err := os.ReadFile(filepath.Join(directory, "script.json"))
		play := script{Events: []string{chatEvent(`{"content":"ok"}`, "")}}
		if err == nil {
			play = script{}
			json.Unmarshal(content, &play)
			name := filepath.Join(directory, fmt.Sprintf("asked-%d.json", time.Now().UnixNano()))
			os.WriteFile(name+".new", append([]byte(r.URL.Path+"\n"), body...), 0o600)
			os.Rename(name+".new", name)
			if earlier, _ := filepath.Glob(filepath.Join(directory, "asked-*.json")); len(earlier) <= play.CutFirst {
				play.Events, play.Hangup = play.Events[:play.CutAfter], true
			}
		}
		if play.Status != 0 {
			w.WriteHeader(play.Status)
		}
		if play.Body != "" {
			io.WriteString(w, play.Body)
			return
		}
		for _, event := range play.Events {
			time.Sleep(time.Duration(play.PauseMS) * time.Millisecond)
			io.WriteString(w, "data: "+event+"\n\n")
			w.(http.Flusher).Flush()
		}
		if play.Stuck {
			signal.Ignore(syscall.SIGTERM)
			stuck.Add(1)
		}
		if play.Hang {
			<-r.Context().Done()
			os.WriteFile(filepath.Join(directory, "cancelled"), nil, 0o600)
		}
		if play.Hang || play.Hangup {
			panic(http.ErrAbortHandler)
		}
		if r.URL.Path == "/v1/chat/completions" && !play.NoDone {
			io.WriteString(w, "data: "+chatEvent(`{}`, "stop")+"\n\ndata: [DONE]\n\n")
		}
	})
	listener, err := net.Listen("tcp", net.JoinHostPort(argument("--host"), argument("--port")))
	if err != nil {
		os.Exit(1)
	}
	http.Serve(listener, mux)
	os.Exit(1)
}

func chatEvent(delta, finish string) string {
	reason, extra := "null", ""
	if finish != "" {
		reason, extra = strconv.Quote(finish), ","+timings
	}
	return `{"object":"chat.completion.chunk","model":"/private/engine/model.gguf","choices":[{"index":0,"delta":` + delta + `,"finish_reason":` + reason + `}]` + extra + `}`
}

func callEvent(index int, id, name, arguments string) string {
	function := map[string]any{"arguments": arguments}
	call := map[string]any{"index": index, "function": function}
	if id != "" {
		call["id"], call["type"], function["name"] = id, "function", name
	}
	encoded, _ := json.Marshal(map[string]any{"tool_calls": []any{call}})
	return chatEvent(string(encoded), "")
}

type conversation struct {
	status  int
	header  http.Header
	raw     string
	text    string
	thought string
	calls   map[int][3]string
	finish  string
	failed  string
	done    bool
}

func readConversation(t *testing.T, response *http.Response) conversation {
	t.Helper()
	defer response.Body.Close()
	content, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	got := conversation{status: response.StatusCode, header: response.Header, raw: string(content), calls: map[int][3]string{}}
	for line := range strings.Lines(got.raw) {
		data, isData := strings.CutPrefix(line, "data: ")
		if !isData {
			continue
		}
		if strings.TrimSpace(data) == "[DONE]" {
			got.done = true
			continue
		}
		var event struct {
			Error *struct {
				Type string `json:"type"`
			} `json:"error"`
			Choices []struct {
				Delta struct {
					Content   string `json:"content"`
					Reasoning string `json:"reasoning_content"`
					Calls     []struct {
						Index    int    `json:"index"`
						ID       string `json:"id"`
						Function struct {
							Name      string `json:"name"`
							Arguments string `json:"arguments"`
						} `json:"function"`
					} `json:"tool_calls"`
				} `json:"delta"`
				Finish string `json:"finish_reason"`
			} `json:"choices"`
		}
		if err := json.Unmarshal([]byte(data), &event); err != nil {
			t.Fatalf("the client received a damaged event: %v: %q", err, data)
		}
		if event.Error != nil {
			got.failed = event.Error.Type
		}
		for _, choice := range event.Choices {
			got.text += choice.Delta.Content
			got.thought += choice.Delta.Reasoning
			got.finish += choice.Finish
			for _, call := range choice.Delta.Calls {
				known := got.calls[call.Index]
				got.calls[call.Index] = [3]string{known[0] + call.ID, known[1] + call.Function.Name, known[2] + call.Function.Arguments}
			}
		}
	}
	return got
}

type scriptedCluster struct {
	directory   string
	address     string
	api         string
	key         string
	coordinator *process
	worker      *process
}

func scriptedIdle(worker *tesserav1.Worker) bool {
	return worker != nil && worker.Available && worker.ReservedSlots == 0
}

func startScriptedCluster(t *testing.T, id string, markers ...string) *scriptedCluster {
	t.Helper()
	coordinator, address := startCoordinator(t, "127.0.0.1:0")
	c := &scriptedCluster{directory: t.TempDir(), address: address, coordinator: coordinator}
	c.worker = startScriptedWorker(t, address, id, c.directory, markers...)
	key, err := os.ReadFile(stateOf(address) + "/api.key")
	if err != nil {
		t.Fatal(err)
	}
	api, _ := apiAddresses.Load(address)
	c.api, c.key = api.(string), strings.TrimSpace(string(key))
	return c
}

func startScriptedWorker(t *testing.T, address, id, directory string, markers ...string) *process {
	t.Helper()
	write := func(name, content string, mode os.FileMode) string {
		path := filepath.Join(directory, name)
		if err := os.WriteFile(path, []byte(content), mode); err != nil {
			t.Fatal(err)
		}
		return path
	}
	for _, marker := range markers {
		write(marker, "", 0o600)
	}
	engine := write("engine", fmt.Sprintf("#!/bin/sh\n%s='%s' exec '%s' \"$@\"\n", scriptedEngine, directory, os.Args[0]), 0o700)
	model := write("scripted.gguf", "weights", 0o600)
	worker := startProcess(t, nil, "join", "--coordinator", address, "--token-file", workerToken(t, address, id), "--id", id,
		"--engine", engine, "--model", model, "--slots", "2", "--context", strconv.Itoa(scriptedContext))
	if joined := awaitWorker(t, address, id, "available", scriptedIdle); !joined.Status.SavesConversations {
		t.Error("the worker does not say that it keeps conversations")
	}
	return worker
}

func (c *scriptedCluster) write(t *testing.T, name, content string, mode os.FileMode) string {
	t.Helper()
	path := filepath.Join(c.directory, name)
	if err := os.WriteFile(path, []byte(content), mode); err != nil {
		t.Fatal(err)
	}
	return path
}

func (c *scriptedCluster) send(ctx context.Context, t *testing.T, play script, path, body string) *http.Response {
	t.Helper()
	encoded, err := json.Marshal(play)
	if err != nil {
		t.Fatal(err)
	}
	old, _ := filepath.Glob(filepath.Join(c.directory, "asked-*.json"))
	for _, name := range append(old, filepath.Join(c.directory, "cancelled")) {
		os.Remove(name)
	}
	c.write(t, "script.json", string(encoded), 0o600)
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+c.api+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+c.key)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	return response
}

func (c *scriptedCluster) asked(t *testing.T) (string, []map[string]any) {
	t.Helper()
	names, _ := filepath.Glob(filepath.Join(c.directory, "asked-*.json"))
	slices.Sort(names)
	path := ""
	var bodies []map[string]any
	for _, name := range names {
		content, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		line, encoded, _ := strings.Cut(string(content), "\n")
		var body map[string]any
		if err := json.Unmarshal([]byte(encoded), &body); err != nil {
			t.Fatal(err)
		}
		path, bodies = line, append(bodies, body)
	}
	return path, bodies
}

func (c *scriptedCluster) stop(t *testing.T) {
	t.Helper()
	c.worker.signal(t, syscall.SIGTERM)
	c.worker.expectExit(t, 0)
	c.coordinator.signal(t, syscall.SIGTERM)
	c.coordinator.expectExit(t, 0)
}

func TestCodingClientRequests(t *testing.T) {
	cluster := startScriptedCluster(t, "scripted")
	directory, address, idle := cluster.directory, cluster.address, scriptedIdle
	send, asked := cluster.send, cluster.asked
	const (
		chat     = "/v1/chat/completions"
		messages = "/v1/messages"
		opening  = `{"model":"scripted.gguf","messages":[{"role":"user","content":"fix it"}]`
		tools    = `,"tools":[{"type":"function","function":{"name":"edit","parameters":{"type":"object"}}}]`
		stream   = `,"stream":true}`
	)
	arguments := `{"path":"a \"b\".go","new":"line\n\ttab \\ 世界 😀"}`
	var split []string
	for i, piece := range strings.SplitAfter(arguments, "") {
		id, name := "", ""
		if i == 0 {
			id, name = "c1", "edit"
		}
		split = append(split, callEvent(0, id, name, piece))
	}
	long := `{"new":"` + strings.Repeat("x", 300_000) + `"}`

	for name, test := range map[string]struct {
		play   script
		body   string
		status int
		want   conversation
		check  func(t *testing.T, got conversation, sent []map[string]any)
	}{
		"plain text": {
			play: script{Events: []string{chatEvent(`{"content":"hé"}`, ""), chatEvent(`{"content":"llo 世界"}`, "")}},
			body: opening + stream, want: conversation{text: "héllo 世界", finish: "stop", done: true},
		},
		"a tool call split into single characters": {
			play: script{Events: split}, body: opening + tools + stream,
			want: conversation{calls: map[int][3]string{0: {"c1", "edit", arguments}}, finish: "stop", done: true},
		},
		"two tool calls whose pieces alternate": {
			play: script{Events: []string{callEvent(0, "c1", "edit", `{"a":`), callEvent(1, "c2", "read", `{"b":`), callEvent(0, "", "", `1}`), callEvent(1, "", "", `2}`)}},
			body: opening + tools + stream,
			want: conversation{calls: map[int][3]string{0: {"c1", "edit", `{"a":1}`}, 1: {"c2", "read", `{"b":2}`}}, finish: "stop", done: true},
		},
		"thinking, text and then a tool call": {
			play: script{Events: []string{chatEvent(`{"reasoning_content":"hmm"}`, ""), chatEvent(`{"content":"I will edit"}`, ""), callEvent(0, "c1", "edit", `{}`)}},
			body: opening + tools + stream,
			want: conversation{thought: "hmm", text: "I will edit", calls: map[int][3]string{0: {"c1", "edit", `{}`}}, finish: "stop", done: true},
		},
		"tool arguments that are not JSON": {
			play: script{Events: []string{callEvent(0, "c1", "edit", `{"path": oops`)}}, body: opening + tools + stream,
			want: conversation{calls: map[int][3]string{0: {"c1", "edit", `{"path": oops`}}, finish: "stop", done: true},
		},
		"a very long tool argument in one event": {
			play: script{Events: []string{callEvent(0, "c1", "edit", long)}}, body: opening + tools + stream,
			want: conversation{calls: map[int][3]string{0: {"c1", "edit", long}}, finish: "stop", done: true},
		},
		"a tool result in the conversation": {
			play: script{Events: []string{chatEvent(`{"content":"done"}`, "")}},
			body: `{"model":"scripted.gguf","messages":[{"role":"user","content":"go"},{"role":"assistant","content":null,"tool_calls":[{"id":"c1","type":"function","function":{"name":"edit","arguments":"{\"n\":12345678901234567890}"}}]},{"role":"tool","tool_call_id":"c1","content":"ok\r\n世界"}]` + tools + stream,
			want: conversation{text: "done", finish: "stop", done: true},
			check: func(t *testing.T, _ conversation, sent []map[string]any) {
				turns := sent[0]["messages"].([]any)
				call := turns[1].(map[string]any)["tool_calls"].([]any)[0].(map[string]any)["function"].(map[string]any)["arguments"]
				result := turns[2].(map[string]any)
				if len(turns) != 3 || call != `{"n":12345678901234567890}` || result["content"] != "ok\r\n世界" || result["tool_call_id"] != "c1" {
					t.Fatalf("the engine was sent %v", turns)
				}
			},
		},
		"a complete answer without streaming": {
			play: script{Body: `{"object":"chat.completion","model":"/private/engine/model.gguf","choices":[{"message":{"role":"assistant","content":null,"tool_calls":[{"id":"c1","function":{"name":"edit","arguments":"{}"}}]},"finish_reason":"tool_calls"}],` + timings + `}`},
			body: opening + tools + `}`,
			check: func(t *testing.T, got conversation, _ []map[string]any) {
				if !strings.Contains(got.raw, `"tool_calls":[{`) || !strings.Contains(got.raw, `"finish_reason":"tool_calls"`) {
					t.Fatalf("got %s", got.raw)
				}
			},
		},
		"a damaged event before any text": {
			play: script{Events: []string{`{"choices":[`}}, body: opening + tools + stream, status: 502,
		},
		"a damaged event after some text": {
			play: script{Events: []string{chatEvent(`{"content":"so far"}`, ""), `{"choices":[`}}, body: opening + tools + stream,
			want: conversation{text: "so far", failed: "interrupted_error"},
		},
		"the engine hangs up inside a tool call": {
			play: script{Events: []string{callEvent(0, "c1", "edit", `{"path":"a`)}, Hangup: true}, body: opening + tools + stream,
			want: conversation{calls: map[int][3]string{0: {"c1", "edit", `{"path":"a`}}, failed: "interrupted_error"},
		},
		"the engine stops without finishing": {
			play: script{Events: []string{chatEvent(`{"content":"so far"}`, "")}, NoDone: true}, body: opening + tools + stream,
			want: conversation{text: "so far", failed: "interrupted_error"},
		},
		"the engine reports an error inside the stream": {
			play: script{Events: []string{chatEvent(`{"content":"so far"}`, ""), `{"error":{"code":500,"message":"out of memory"}}`}}, body: opening + tools + stream,
			want: conversation{text: "so far", failed: "interrupted_error"},
		},
		"more context than the model has": {
			play: script{Status: 400, Body: `{"error":{"code":400,"message":"request (40000 tokens) exceeds the available context size (32768 tokens), try increasing it","type":"exceed_context_size_error"}}`},
			body: opening + tools + stream, status: 422,
			check: func(t *testing.T, got conversation, sent []map[string]any) {
				if len(sent) != 1 || !strings.Contains(got.raw, `"the model rejected the request: request (40000 tokens) exceeds the available context size (32768 tokens)`) {
					t.Fatalf("asked %d times, got %s", len(sent), got.raw)
				}
			},
		},
		"fields only a hosted service uses": {
			play: script{Events: []string{chatEvent(`{"content":"hi"}`, "")}},
			body: opening + tools + `,"user":"someone","store":false,"metadata":{"a":"b"},"prompt_cache_key":"k","service_tier":"auto"` + stream,
			want: conversation{text: "hi", finish: "stop", done: true},
			check: func(t *testing.T, got conversation, sent []map[string]any) {
				if ignored := got.header.Get("Tessera-Ignored-Fields"); ignored != "metadata, prompt_cache_key, service_tier, store, user" {
					t.Fatalf("ignored fields are listed as %q", ignored)
				}
				for _, field := range []string{"user", "store", "metadata", "prompt_cache_key", "service_tier"} {
					if sent[0][field] != nil {
						t.Errorf("the engine was sent %s", field)
					}
				}
			},
		},
		"the same fields without tools": {
			play: script{Events: []string{chatEvent(`{"content":"hi"}`, "")}}, body: opening + `,"user":"someone"` + stream,
			want: conversation{text: "hi", finish: "stop", done: true},
			check: func(t *testing.T, got conversation, _ []map[string]any) {
				if got.header.Get("Tessera-Ignored-Fields") != "user" {
					t.Fatalf("got %v", got.header)
				}
			},
		},
		"settings the engine understands": {
			play: script{Events: []string{chatEvent(`{"content":"hi"}`, "")}},
			body: opening + `,"reasoning_effort":"low","frequency_penalty":0.5,"presence_penalty":0.25,"stop":["END"]` + stream,
			want: conversation{text: "hi", finish: "stop", done: true},
			check: func(t *testing.T, got conversation, sent []map[string]any) {
				if s := sent[0]; s["reasoning_effort"] != "low" || s["frequency_penalty"] != 0.5 || s["presence_penalty"] != 0.25 || !reflect.DeepEqual(s["stop"], []any{"END"}) || got.header.Get("Tessera-Ignored-Fields") != "" {
					t.Fatalf("the engine was sent %v", s)
				}
			},
		},
		"reasoning effort on its own": {
			play: script{Events: []string{chatEvent(`{"content":"hi"}`, "")}}, body: opening + `,"reasoning_effort":"none"` + stream,
			want: conversation{text: "hi", finish: "stop", done: true},
			check: func(t *testing.T, _ conversation, sent []map[string]any) {
				if sent[0]["reasoning_effort"] != "none" {
					t.Fatalf("the engine was sent %v", sent[0])
				}
			},
		},
		"a setting that cannot be honoured": {
			body: opening + tools + `,"logprobs":true` + stream, status: 400,
			check: func(t *testing.T, got conversation, sent []map[string]any) {
				if len(sent) != 0 || !strings.Contains(got.raw, "logprobs") {
					t.Fatalf("asked %d times, got %s", len(sent), got.raw)
				}
			},
		},
		"instructions from a developer": {
			play: script{Events: []string{chatEvent(`{"content":"hi"}`, "")}},
			body: `{"model":"scripted.gguf","messages":[{"role":"developer","content":"be brief"},{"role":"user","content":"developer"}]` + stream,
			want: conversation{text: "hi", finish: "stop", done: true},
			check: func(t *testing.T, _ conversation, sent []map[string]any) {
				first, second := sent[0]["messages"].([]any)[0].(map[string]any), sent[0]["messages"].([]any)[1].(map[string]any)
				if first["role"] != "system" || first["content"] != "be brief" || second["role"] != "user" || second["content"] != "developer" {
					t.Fatalf("the engine was sent %v", sent[0]["messages"])
				}
			},
		},
		"more output than is allowed": {
			play: script{Events: []string{chatEvent(`{"content":"hi"}`, "")}}, body: opening + `,"max_completion_tokens":32000` + stream,
			want: conversation{text: "hi", finish: "stop", done: true},
			check: func(t *testing.T, got conversation, sent []map[string]any) {
				if sent[0]["max_tokens"] != float64(4096) || got.header.Get("Tessera-Max-Tokens") != "4096" {
					t.Fatalf("the engine was sent %v, the client was told %q", sent[0]["max_tokens"], got.header.Get("Tessera-Max-Tokens"))
				}
			},
		},
		"more output than is allowed, with tools": {
			play: script{Events: []string{chatEvent(`{"content":"hi"}`, "")}}, body: opening + tools + `,"max_tokens":32000` + stream,
			want: conversation{text: "hi", finish: "stop", done: true},
			check: func(t *testing.T, got conversation, sent []map[string]any) {
				if sent[0]["max_tokens"] != float64(4096) || got.header.Get("Tessera-Max-Tokens") != "4096" {
					t.Fatalf("the engine was sent %v, the client was told %q", sent[0]["max_tokens"], got.header.Get("Tessera-Max-Tokens"))
				}
			},
		},
		"a very long answer without streaming": {
			play: script{Body: `{"choices":[{"message":{"role":"assistant","content":"` + strings.Repeat("y", 900_000) + `"},"finish_reason":"stop"}],` + timings + `}`},
			body: opening + tools + `}`,
			check: func(t *testing.T, got conversation, _ []map[string]any) {
				if strings.Count(got.raw, "y") != 900_000 {
					t.Fatalf("%d bytes arrived", len(got.raw))
				}
			},
		},
		"an answer larger than the limit": {
			play: script{Body: `{"choices":[{"message":{"role":"assistant","content":"` + strings.Repeat("y", 1_100_000) + `"},"finish_reason":"stop"}],` + timings + `}`},
			body: opening + tools + `}`, status: 502,
			check: func(t *testing.T, got conversation, sent []map[string]any) {
				if len(sent) != 1 || !strings.Contains(got.raw, "larger than") {
					t.Fatalf("asked %d times, got %.300s", len(sent), got.raw)
				}
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			got := readConversation(t, send(t.Context(), t, test.play, chat, test.body))
			if got.status != cmp.Or(test.status, 200) {
				t.Fatalf("status %d: %.400s", got.status, got.raw)
			}
			if strings.Contains(got.raw, "/private/engine") || strings.Contains(got.raw, "predicted_ms") || strings.Contains(got.raw, "forward request") {
				t.Errorf("engine details reached the client: %.400s", got.raw)
			}
			if test.want.finish != "" || test.want.failed != "" {
				if test.want.calls == nil {
					test.want.calls = map[int][3]string{}
				}
				test.want.status, test.want.header, test.want.raw = got.status, got.header, got.raw
				if !reflect.DeepEqual(got, test.want) {
					t.Fatalf("got text %q, thought %q, calls %.300v, finish %q, failed %q, done %v", got.text, got.thought, got.calls, got.finish, got.failed, got.done)
				}
			}
			if test.check != nil {
				_, sent := asked(t)
				test.check(t, got, sent)
			}
		})
	}

	t.Run("a client that leaves", func(t *testing.T) {
		ctx, leave := context.WithCancel(t.Context())
		response := send(ctx, t, script{Events: []string{callEvent(0, "c1", "edit", `{"a`)}, Hang: true}, chat, opening+tools+stream)
		if _, err := io.ReadFull(response.Body, make([]byte, 20)); err != nil {
			t.Fatal(err)
		}
		leave()
		response.Body.Close()
		deadline := time.Now().Add(10 * time.Second)
		for {
			if _, err := os.Stat(filepath.Join(directory, "cancelled")); err == nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("the engine kept working after the client left")
			}
			time.Sleep(10 * time.Millisecond)
		}
		awaitWorker(t, address, "scripted", "free again", idle)
		again := readConversation(t, send(t.Context(), t, script{Events: []string{chatEvent(`{"content":"hi"}`, "")}}, chat, opening+stream))
		if again.text != "hi" || !again.done {
			t.Fatalf("the next request got %+v", again)
		}
	})

	toolEvents := []string{
		`{"type":"message_start","message":{"id":"m1","role":"assistant","model":"/private/engine/model.gguf","content":[]}}`,
		`{"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"t1","name":"edit","input":{}}}`,
		`{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"path\":\"a"}}`,
		`{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":".go\"}"}}`,
		`{"type":"content_block_stop","index":0}`,
		`{"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":7},` + timings + `}`,
		`{"type":"message_stop"}`,
	}
	claude := `{"model":"scripted.gguf","max_tokens":100,"metadata":{"user_id":"someone"},"tools":[{"name":"edit","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"fix it"}]`
	t.Run("a split tool call in the messages format", func(t *testing.T) {
		got := readConversation(t, send(t.Context(), t, script{Events: toolEvents}, messages, claude+stream))
		path, sent := asked(t)
		if got.status != 200 || path != messages || len(sent) != 1 || sent[0]["metadata"] != nil || got.done ||
			strings.Count(got.raw, "event: ") != len(toolEvents) || !strings.HasSuffix(got.raw, "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n") ||
			!strings.Contains(got.raw, `"partial_json":"{\"path\":\"a"`) || !strings.Contains(got.raw, `"partial_json":".go\"}"`) || strings.Contains(got.raw, "/private/engine") {
			t.Fatalf("%d on %s: %s", got.status, path, got.raw)
		}
	})
	t.Run("a cut tool call in the messages format", func(t *testing.T) {
		got := readConversation(t, send(t.Context(), t, script{Events: toolEvents[:3], Hangup: true}, messages, claude+stream))
		if !strings.Contains(got.raw, "event: error\ndata: ") || strings.Contains(got.raw, "message_stop") || strings.Contains(got.raw, "stop_reason") {
			t.Fatalf("got %s", got.raw)
		}
	})
	t.Run("counting tokens", func(t *testing.T) {
		got := readConversation(t, send(t.Context(), t, script{Body: `{"input_tokens":42}`}, messages+"/count_tokens", claude+`}`))
		if path, _ := asked(t); got.status != 200 || strings.TrimSpace(got.raw) != `{"input_tokens":42}` || path != messages+"/count_tokens" {
			t.Fatalf("%d on %s: %s", got.status, path, got.raw)
		}
	})

	cluster.stop(t)
}
