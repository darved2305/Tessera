package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"
)

const (
	responsesPath = "/v1/responses"
	engineModel   = "/private/engine/model.gguf"
)

func responseEvent(kind string, fields map[string]any) string {
	event := map[string]any{"type": kind}
	for name, value := range fields {
		event[name] = value
	}
	encoded, _ := json.Marshal(event)
	return string(encoded)
}

func responseStart() []string {
	started := map[string]any{"id": "resp_1", "object": "response", "status": "in_progress"}
	return []string{
		responseEvent("response.created", map[string]any{"response": started}),
		responseEvent("response.in_progress", map[string]any{"response": started}),
	}
}

func responseEnd(status string, outputTokens int, output ...any) string {
	return `{"type":"response.completed","response":{"id":"resp_1","object":"response","status":"` + status + `","model":"` + engineModel +
		`","output":` + mustJSON(output) + `,"usage":{"input_tokens":9,"output_tokens":` + fmt.Sprint(outputTokens) +
		`,"total_tokens":18,"input_tokens_details":{"cached_tokens":0}}},` + timings + `}`
}

func mustJSON(value any) string {
	if value == nil {
		return "[]"
	}
	encoded, _ := json.Marshal(value)
	return string(encoded)
}

func textEvents(pieces ...string) []string {
	item := map[string]any{"id": "msg_1", "type": "message", "role": "assistant", "status": "in_progress", "content": []any{}}
	events := []string{
		responseEvent("response.output_item.added", map[string]any{"output_index": 0, "item": item}),
		responseEvent("response.content_part.added", map[string]any{"output_index": 0, "content_index": 0, "item_id": "msg_1", "part": map[string]any{"type": "output_text", "text": ""}}),
	}
	for _, piece := range pieces {
		events = append(events, responseEvent("response.output_text.delta", map[string]any{"output_index": 0, "content_index": 0, "item_id": "msg_1", "delta": piece}))
	}
	whole := strings.Join(pieces, "")
	done := map[string]any{"id": "msg_1", "type": "message", "role": "assistant", "status": "completed", "content": []any{map[string]any{"type": "output_text", "text": whole}}}
	return append(events,
		responseEvent("response.output_text.done", map[string]any{"output_index": 0, "content_index": 0, "item_id": "msg_1", "text": whole}),
		responseEvent("response.output_item.done", map[string]any{"output_index": 0, "item": done}))
}

func reasoningEvents(pieces ...string) []string {
	item := map[string]any{"id": "rs_1", "type": "reasoning", "summary": []any{}, "content": []any{}, "encrypted_content": "", "status": "in_progress"}
	events := []string{responseEvent("response.output_item.added", map[string]any{"output_index": 0, "item": item})}
	for _, piece := range pieces {
		events = append(events, responseEvent("response.reasoning_text.delta", map[string]any{"output_index": 0, "content_index": 0, "item_id": "rs_1", "delta": piece}))
	}
	return events
}

func callEvents(index int, id, name string, pieces ...string) []string {
	item := map[string]any{"id": "fc_" + id, "call_id": "call_" + id, "name": name, "arguments": "", "type": "function_call", "status": "in_progress"}
	events := []string{responseEvent("response.output_item.added", map[string]any{"output_index": index, "item": item})}
	for _, piece := range pieces {
		events = append(events, responseEvent("response.function_call_arguments.delta", map[string]any{"output_index": index, "item_id": "fc_" + id, "delta": piece}))
	}
	done := map[string]any{"id": "fc_" + id, "call_id": "call_" + id, "name": name, "arguments": strings.Join(pieces, ""), "type": "function_call", "status": "completed"}
	return append(events, responseEvent("response.output_item.done", map[string]any{"output_index": index, "item": done}))
}

func joined(parts ...[]string) []string {
	return slices.Concat(parts...)
}

type responseAnswer struct {
	status    int
	header    http.Header
	raw       string
	types     []string
	text      string
	reasoning string
	calls     map[string][2]string
	ended     string
	reason    string
	message   string
}

func readResponse(t *testing.T, response *http.Response) responseAnswer {
	t.Helper()
	defer response.Body.Close()
	content, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	got := responseAnswer{status: response.StatusCode, header: response.Header, raw: string(content), calls: map[string][2]string{}}
	if !strings.HasPrefix(response.Header.Get("Content-Type"), "text/event-stream") {
		return got
	}
	named := ""
	for line := range strings.Lines(got.raw) {
		line = strings.TrimSuffix(line, "\n")
		if name, isName := strings.CutPrefix(line, "event: "); isName {
			named = name
			continue
		}
		data, isData := strings.CutPrefix(line, "data: ")
		if !isData {
			continue
		}
		var event struct {
			Type   string `json:"type"`
			Delta  string `json:"delta"`
			ItemID string `json:"item_id"`
			Item   struct {
				ID   string `json:"id"`
				Type string `json:"type"`
				Name string `json:"name"`
			} `json:"item"`
			Response struct {
				Status     string `json:"status"`
				Incomplete *struct {
					Reason string `json:"reason"`
				} `json:"incomplete_details"`
				Error *struct {
					Message string `json:"message"`
				} `json:"error"`
			} `json:"response"`
		}
		if err := json.Unmarshal([]byte(data), &event); err != nil {
			t.Fatalf("the client received a damaged event: %v: %q", err, data)
		}
		if event.Type != named {
			t.Fatalf("the event line says %q but the data says %q", named, event.Type)
		}
		got.types = append(got.types, event.Type)
		switch event.Type {
		case "response.output_text.delta":
			got.text += event.Delta
		case "response.reasoning_text.delta":
			got.reasoning += event.Delta
		case "response.output_item.added":
			if event.Item.Type == "function_call" {
				got.calls[event.Item.ID] = [2]string{event.Item.Name, ""}
			}
		case "response.function_call_arguments.delta":
			call := got.calls[event.ItemID]
			got.calls[event.ItemID] = [2]string{call[0], call[1] + event.Delta}
		case "response.completed", "response.incomplete", "response.failed":
			if got.ended != "" {
				t.Fatalf("the response ended twice: %s then %s", got.ended, event.Type)
			}
			got.ended = event.Type
			if event.Response.Incomplete != nil {
				got.reason = event.Response.Incomplete.Reason
			}
			if event.Response.Error != nil {
				got.message = event.Response.Error.Message
			}
		}
	}
	return got
}

func (a responseAnswer) count(kind string) int {
	return strings.Count(strings.Join(a.types, "\n")+"\n", kind+"\n")
}

func TestCodexRequests(t *testing.T) {
	cluster := startScriptedCluster(t, "codex")
	const opening = `{"model":"scripted.gguf","stream":true,"input":`
	tools := `"tools":[{"type":"function","name":"exec_command","description":"run","strict":false,"parameters":{"type":"object","properties":{"cmd":{"type":"string"}}}}]`
	ask := opening + `[{"type":"message","role":"user","content":[{"type":"input_text","text":"fix it"}]}],` + tools + `}`
	arguments := `{"cmd":"printf 'a \"b\"\n\ttab \\ 世界 😀'"}`
	long := `{"cmd":"` + strings.Repeat("x", 300_000) + `"}`
	finished := responseEnd("completed", 9)
	patchTool := `"tools":[{"type":"custom","name":"apply_patch","description":"Edit files.","format":{"type":"grammar","syntax":"lark","definition":"start: begin_patch hunk+ end_patch\nbegin_patch: \"*** Begin Patch\" LF\n"}}]`
	followUp := `[{"type":"message","id":"msg_dev","role":"developer","content":[{"type":"input_text","text":"be careful"}]},` +
		`{"type":"message","id":"msg_u1","role":"user","content":[{"type":"input_text","text":"list"}]},` +
		`{"type":"reasoning","id":"rs_1","summary":[],"content":[{"type":"reasoning_text","text":"I should run ls"}],"encrypted_content":""},` +
		`{"type":"function_call","id":"fc_1","call_id":"call_1","name":"exec_command","arguments":"{\"n\":12345678901234567890}"},` +
		`{"type":"function_call_output","call_id":"call_1","output":"ok\r\n世界"}]`

	for name, test := range map[string]struct {
		play   script
		body   string
		status int
		want   responseAnswer
		check  func(t *testing.T, got responseAnswer, sent []map[string]any)
	}{
		"plain text": {
			play: script{Events: joined(responseStart(), textEvents("hé", "llo 世界"), []string{finished})},
			body: ask, want: responseAnswer{text: "héllo 世界", ended: "response.completed"},
			check: func(t *testing.T, got responseAnswer, _ []map[string]any) {
				if got.count("response.created") != 1 || got.types[0] != "response.created" || got.types[len(got.types)-1] != "response.completed" {
					t.Fatalf("events arrived as %v", got.types)
				}
				if !strings.Contains(got.raw, `"model":"scripted.gguf"`) || strings.Contains(got.raw, "[DONE]") {
					t.Fatalf("got %s", got.raw)
				}
			},
		},
		"text from a single string input": {
			play: script{Events: joined(responseStart(), textEvents("hi"), []string{finished})},
			body: opening + `"say hi"}`, want: responseAnswer{text: "hi", ended: "response.completed"},
			check: func(t *testing.T, _ responseAnswer, sent []map[string]any) {
				if sent[0]["input"] != "say hi" {
					t.Fatalf("the engine was sent %v", sent[0]["input"])
				}
			},
		},
		"thinking and then text": {
			play: script{Events: joined(responseStart(), reasoningEvents("hm", "m"), textEvents("done"), []string{finished})},
			body: ask, want: responseAnswer{reasoning: "hmm", text: "done", ended: "response.completed"},
		},
		"a tool call split into single characters": {
			play: script{Events: joined(responseStart(), callEvents(0, "1", "exec_command", strings.Split(arguments, "")...), []string{finished})},
			body: ask, want: responseAnswer{calls: map[string][2]string{"fc_1": {"exec_command", arguments}}, ended: "response.completed"},
		},
		"two tool calls in one answer": {
			play: script{Events: joined(responseStart(), callEvents(0, "1", "exec_command", `{"cmd":`, `"ls"}`), callEvents(1, "2", "exec_command", `{"cmd":"pwd"}`), []string{finished})},
			body: ask, want: responseAnswer{calls: map[string][2]string{"fc_1": {"exec_command", `{"cmd":"ls"}`}, "fc_2": {"exec_command", `{"cmd":"pwd"}`}}, ended: "response.completed"},
		},
		"text and then a tool call": {
			play: script{Events: joined(responseStart(), textEvents("I will look"), callEvents(1, "1", "exec_command", `{}`), []string{finished})},
			body: ask, want: responseAnswer{text: "I will look", calls: map[string][2]string{"fc_1": {"exec_command", `{}`}}, ended: "response.completed"},
		},
		"a very long tool argument in one event": {
			play: script{Events: joined(responseStart(), callEvents(0, "1", "exec_command", long), []string{finished})},
			body: ask, want: responseAnswer{calls: map[string][2]string{"fc_1": {"exec_command", long}}, ended: "response.completed"},
		},
		"an answer cut at the output limit": {
			play: script{Events: joined(responseStart(), textEvents("one two"), []string{responseEnd("completed", 3)})},
			body: opening + `"count",` + `"max_output_tokens":3}`, want: responseAnswer{text: "one two", ended: "response.incomplete", reason: "max_output_tokens"},
		},
		"an answer that ends below the output limit": {
			play: script{Events: joined(responseStart(), textEvents("one"), []string{responseEnd("completed", 2)})},
			body: opening + `"count",` + `"max_output_tokens":3}`, want: responseAnswer{text: "one", ended: "response.completed"},
		},
		"a whole answer with a tool call": {
			play: script{Body: `{"id":"resp_1","object":"response","status":"completed","model":"` + engineModel + `","output":[{"id":"fc_1","type":"function_call","call_id":"call_1","name":"exec_command","arguments":"{}","status":"completed"}],"usage":{"input_tokens":9,"output_tokens":5}}`},
			body: strings.Replace(ask, `"stream":true,`, "", 1),
			check: func(t *testing.T, got responseAnswer, _ []map[string]any) {
				var whole map[string]any
				if err := json.Unmarshal([]byte(got.raw), &whole); err != nil || whole["model"] != "scripted.gguf" || whole["status"] != "completed" || !strings.Contains(got.raw, `"call_id":"call_1"`) {
					t.Fatalf("got %v: %s", err, got.raw)
				}
			},
		},
		"a whole answer cut at the output limit": {
			play: script{Body: `{"id":"resp_1","object":"response","status":"completed","model":"` + engineModel + `","output":[],"usage":{"input_tokens":9,"output_tokens":4}}`},
			body: `{"model":"scripted.gguf","input":"count","max_output_tokens":4}`,
			check: func(t *testing.T, got responseAnswer, _ []map[string]any) {
				if !strings.Contains(got.raw, `"status":"incomplete"`) || !strings.Contains(got.raw, `"reason":"max_output_tokens"`) {
					t.Fatalf("got %s", got.raw)
				}
			},
		},
		"a damaged event before any output": {
			play: script{Events: joined(responseStart(), []string{`{"type":"response.output_text.delta","delta":`})}, body: ask, status: 502,
			check: func(t *testing.T, got responseAnswer, sent []map[string]any) {
				if len(sent) != 3 || !strings.Contains(got.raw, `"error":{"code":"server_error"`) {
					t.Fatalf("asked %d times, got %s", len(sent), got.raw)
				}
			},
		},
		"a damaged event after some text": {
			play: script{Events: joined(responseStart(), textEvents("so far")[:3], []string{`{"type":"response.output_text.delta","delta":`})}, body: ask,
			want: responseAnswer{text: "so far", ended: "response.failed", message: "the answer was interrupted after it started"},
		},
		"the engine hangs up inside a tool call": {
			play: script{Events: joined(responseStart(), callEvents(0, "1", "exec_command", `{"cmd":"rm`)[:2]), Hangup: true}, body: ask,
			want: responseAnswer{calls: map[string][2]string{"fc_1": {"exec_command", `{"cmd":"rm`}}, ended: "response.failed", message: "the answer was interrupted after it started"},
			check: func(t *testing.T, got responseAnswer, sent []map[string]any) {
				if len(sent) != 1 || got.count("response.output_item.done") != 0 {
					t.Fatalf("asked %d times, events %v", len(sent), got.types)
				}
			},
		},
		"the engine stops without finishing": {
			play: script{Events: joined(responseStart(), textEvents("so far"))}, body: ask,
			want: responseAnswer{text: "so far", ended: "response.failed", message: "the answer was interrupted after it started"},
		},
		"the engine reports a failed response": {
			play: script{Events: joined(responseStart(), textEvents("so far")[:3], []string{`{"type":"response.failed","response":{"id":"resp_1","status":"failed","error":{"code":"server_error","message":"out of memory"}}}`})},
			body: ask, want: responseAnswer{text: "so far", ended: "response.failed", message: "the answer was interrupted after it started"},
		},
		"the engine reports an error inside the stream": {
			play: script{Events: joined(responseStart(), textEvents("so far")[:3], []string{`{"error":{"code":500,"message":"out of memory"}}`})}, body: ask,
			want: responseAnswer{text: "so far", ended: "response.failed", message: "the answer was interrupted after it started"},
		},
		"the stream is lost before any output and tried again": {
			play: script{Events: joined(responseStart(), textEvents("whole"), []string{finished}), CutFirst: 1, CutAfter: 2},
			body: ask, want: responseAnswer{text: "whole", ended: "response.completed"},
			check: func(t *testing.T, got responseAnswer, sent []map[string]any) {
				if len(sent) != 2 || got.count("response.created") != 1 || got.header.Get("Tessera-Attempts") != "2" || !reflect.DeepEqual(sent[0], sent[1]) {
					t.Fatalf("asked %d times, events %v, attempts %q", len(sent), got.types, got.header.Get("Tessera-Attempts"))
				}
			},
		},
		"the stream is lost after a tool call started": {
			play: script{Events: joined(responseStart(), callEvents(0, "1", "exec_command", `{"cmd":`, `"ls"}`), []string{finished}), CutFirst: 1, CutAfter: 4},
			body: ask, want: responseAnswer{calls: map[string][2]string{"fc_1": {"exec_command", `{"cmd":`}}, ended: "response.failed", message: "the answer was interrupted after it started"},
			check: func(t *testing.T, got responseAnswer, sent []map[string]any) {
				if len(sent) != 1 || got.count("response.output_item.done") != 0 {
					t.Fatalf("asked %d times, events %v", len(sent), got.types)
				}
			},
		},
		"the stream is lost right after a tool call is announced": {
			play: script{Events: joined(responseStart(), callEvents(0, "1", "exec_command", `{}`), []string{finished}), CutFirst: 1, CutAfter: 3},
			body: ask, want: responseAnswer{calls: map[string][2]string{"fc_1": {"exec_command", ""}}, ended: "response.failed", message: "the answer was interrupted after it started"},
			check: func(t *testing.T, _ responseAnswer, sent []map[string]any) {
				if len(sent) != 1 {
					t.Fatalf("asked %d times", len(sent))
				}
			},
		},
		"the stream is lost after the model started thinking": {
			play: script{Events: joined(responseStart(), reasoningEvents("hm"), textEvents("x"), []string{finished}), CutFirst: 1, CutAfter: 4},
			body: ask, want: responseAnswer{reasoning: "hm", ended: "response.failed", message: "the answer was interrupted after it started"},
		},
		"the stream is lost after some text": {
			play: script{Events: joined(responseStart(), textEvents("so", " far"), []string{finished}), CutFirst: 1, CutAfter: 5},
			body: ask, want: responseAnswer{text: "so", ended: "response.failed", message: "the answer was interrupted after it started"},
		},
		"more context than the model has": {
			play: script{Status: 400, Body: `{"error":{"code":400,"message":"request (40000 tokens) exceeds the available context size (32768 tokens), try increasing it","type":"exceed_context_size_error"}}`},
			body: ask, status: 422,
			check: func(t *testing.T, got responseAnswer, sent []map[string]any) {
				if len(sent) != 1 || !strings.Contains(got.raw, `"code":"invalid_prompt"`) || !strings.Contains(got.raw, "exceeds the available context size") {
					t.Fatalf("asked %d times, got %s", len(sent), got.raw)
				}
			},
		},
		"a follow-up exactly as Codex sends it": {
			play: script{Events: joined(responseStart(), textEvents("done"), []string{finished})},
			body: opening + followUp + `,` + tools + `}`, want: responseAnswer{text: "done", ended: "response.completed"},
			check: func(t *testing.T, _ responseAnswer, sent []map[string]any) {
				var want []any
				decodeNumbers(t, followUp, &want)
				if !reflect.DeepEqual(sent[0]["input"], want) {
					t.Fatalf("the engine was sent %v", sent[0]["input"])
				}
			},
		},
		"a reasoning item without text": {
			play: script{Events: joined(responseStart(), textEvents("done"), []string{finished})},
			body: opening + `[{"type":"message","role":"user","content":"go"},{"type":"reasoning","id":"rs_1","summary":[],"encrypted_content":null},{"type":"function_call","call_id":"c1","name":"exec_command","arguments":"{}"},{"type":"function_call_output","call_id":"c1","output":"ok"}]}`,
			want: responseAnswer{text: "done", ended: "response.completed"},
			check: func(t *testing.T, got responseAnswer, sent []map[string]any) {
				input := sent[0]["input"].([]any)
				if len(input) != 3 || input[1].(map[string]any)["type"] != "function_call" || got.header.Get("Tessera-Ignored-Items") != "input[1]" {
					t.Fatalf("the engine was sent %v, the header says %q", input, got.header.Get("Tessera-Ignored-Items"))
				}
			},
		},
		"fields only a hosted service uses": {
			play: script{Events: joined(responseStart(), textEvents("hi"), []string{finished})},
			body: strings.TrimSuffix(ask, "}") + `,"store":false,"include":["reasoning.encrypted_content"],"prompt_cache_key":"k","client_metadata":{"a":"b"},"metadata":{"c":"d"},"service_tier":"auto"}`,
			want: responseAnswer{text: "hi", ended: "response.completed"},
			check: func(t *testing.T, got responseAnswer, sent []map[string]any) {
				if ignored := got.header.Get("Tessera-Ignored-Fields"); ignored != "store, include, metadata, client_metadata, prompt_cache_key, service_tier" {
					t.Fatalf("ignored fields are listed as %q", ignored)
				}
				for _, field := range []string{"store", "include", "prompt_cache_key", "client_metadata", "metadata", "service_tier"} {
					if _, sent := sent[0][field]; sent {
						t.Errorf("the engine was sent %s", field)
					}
				}
			},
		},
		"tools the engine cannot run": {
			play: script{Events: joined(responseStart(), textEvents("hi"), []string{finished})},
			body: opening + `"hi","tools":[{"type":"web_search","external_web_access":false},{"type":"function","name":"exec_command","parameters":{"type":"object"}},{"type":"namespace","name":"goals","tools":[]}]}`,
			want: responseAnswer{text: "hi", ended: "response.completed"},
			check: func(t *testing.T, got responseAnswer, sent []map[string]any) {
				kept := sent[0]["tools"].([]any)
				if len(kept) != 1 || kept[0].(map[string]any)["name"] != "exec_command" || got.header.Get("Tessera-Ignored-Tools") != "web_search, namespace goals" {
					t.Fatalf("the engine was sent %v, the header says %q", kept, got.header.Get("Tessera-Ignored-Tools"))
				}
			},
		},
		"a tool choice naming a function": {
			play: script{Events: joined(responseStart(), callEvents(0, "1", "exec_command", `{}`), []string{finished})},
			body: strings.TrimSuffix(ask, "}") + `,"tool_choice":{"type":"function","name":"exec_command"}}`,
			want: responseAnswer{calls: map[string][2]string{"fc_1": {"exec_command", `{}`}}, ended: "response.completed"},
			check: func(t *testing.T, _ responseAnswer, sent []map[string]any) {
				want := map[string]any{"type": "function", "function": map[string]any{"name": "exec_command"}}
				if !reflect.DeepEqual(sent[0]["tool_choice"], want) {
					t.Fatalf("the engine was sent %v", sent[0]["tool_choice"])
				}
			},
		},
		"a custom tool goes to the engine as a function": {
			play: script{Events: joined(responseStart(), textEvents("hi"), []string{finished})},
			body: opening + `"hi",` + patchTool + `}`, want: responseAnswer{text: "hi", ended: "response.completed"},
			check: func(t *testing.T, got responseAnswer, sent []map[string]any) {
				tool := sent[0]["tools"].([]any)[0].(map[string]any)
				parameters, _ := json.Marshal(tool["parameters"])
				if tool["type"] != "function" || tool["name"] != "apply_patch" || !strings.Contains(tool["description"].(string), "lark grammar:\nstart: begin_patch") ||
					string(parameters) != `{"properties":{"input":{"description":"the whole text for the tool, not JSON","type":"string"}},"required":["input"],"type":"object"}` || got.header.Get("Tessera-Ignored-Tools") != "" {
					t.Fatalf("the engine was sent %v", tool)
				}
			},
		},
		"a custom tool call comes back as one": {
			play: script{Events: joined(responseStart(), callEvents(0, "1", "apply_patch", `{"input":"*** Begin`, ` Patch\n*** Add File: a 世界.txt\n+hi\n*** End Patch\n"}`),
				callEvents(1, "2", "exec_command", `{"cmd":"ls"}`), []string{responseEnd("completed", 9, map[string]any{"id": "fc_1", "type": "function_call", "call_id": "call_1", "name": "apply_patch", "arguments": `{"input":"x"}`})})},
			body: opening + `"add a file",` + strings.Replace(patchTool, `]`, `,{"type":"function","name":"exec_command","parameters":{"type":"object"}}]`, 1) + `}`,
			want: responseAnswer{calls: map[string][2]string{"fc_2": {"exec_command", `{"cmd":"ls"}`}}, ended: "response.completed"},
			check: func(t *testing.T, got responseAnswer, _ []map[string]any) {
				patch := "*** Begin Patch\n*** Add File: a 世界.txt\n+hi\n*** End Patch\n"
				var added, done []map[string]any
				for line := range strings.Lines(got.raw) {
					data, isData := strings.CutPrefix(strings.TrimSpace(line), "data: ")
					var event struct {
						Type   string
						ItemID string `json:"item_id"`
						Item   map[string]any
					}
					if !isData || json.Unmarshal([]byte(data), &event) != nil {
						continue
					}
					if event.ItemID == "fc_1" {
						t.Errorf("an argument event for the custom call reached the client: %s", data)
					}
					switch {
					case event.Type == "response.output_item.added" && event.Item["name"] == "apply_patch":
						added = append(added, event.Item)
					case event.Type == "response.output_item.done" && event.Item["name"] == "apply_patch":
						done = append(done, event.Item)
					}
				}
				if len(added) != 1 || added[0]["type"] != "custom_tool_call" || added[0]["input"] != "" || added[0]["call_id"] != "call_1" ||
					len(done) != 1 || done[0]["type"] != "custom_tool_call" || done[0]["input"] != patch || done[0]["id"] != "fc_1" || done[0]["arguments"] != nil {
					t.Fatalf("added %v, done %v", added, done)
				}
				if !strings.Contains(got.raw, `"output":[{"call_id":"call_1","id":"fc_1","input":"x","name":"apply_patch","type":"custom_tool_call"}]`) {
					t.Fatalf("the final response was not rewritten: %s", got.raw[strings.LastIndex(got.raw, "event:"):])
				}
			},
		},
		"a custom tool call whose arguments are not JSON": {
			play: script{Events: joined(responseStart(), callEvents(0, "1", "apply_patch", `*** Begin Patch`), []string{finished})},
			body: opening + `"add a file",` + patchTool + `}`, want: responseAnswer{ended: "response.completed"},
			check: func(t *testing.T, got responseAnswer, _ []map[string]any) {
				if !strings.Contains(got.raw, `"input":"*** Begin Patch","name":"apply_patch","status":"completed","type":"custom_tool_call"`) {
					t.Fatalf("got %s", got.raw)
				}
			},
		},
		"a custom tool call and its result in a follow-up": {
			play: script{Events: joined(responseStart(), textEvents("done"), []string{finished})},
			body: opening + `[{"type":"message","role":"user","content":"add"},{"type":"custom_tool_call","id":"ctc_1","call_id":"c1","name":"apply_patch","input":"*** Begin Patch\n+\"q\"\n"},` +
				`{"type":"custom_tool_call_output","call_id":"c1","output":"Success. Updated a.txt"}],` + patchTool + `}`,
			want: responseAnswer{text: "done", ended: "response.completed"},
			check: func(t *testing.T, _ responseAnswer, sent []map[string]any) {
				input := sent[0]["input"].([]any)
				call, result := input[1].(map[string]any), input[2].(map[string]any)
				if call["type"] != "function_call" || call["call_id"] != "c1" || call["name"] != "apply_patch" || call["arguments"] != `{"input":"*** Begin Patch\n+\"q\"\n"}` ||
					result["type"] != "function_call_output" || result["call_id"] != "c1" || result["output"] != "Success. Updated a.txt" {
					t.Fatalf("the engine was sent %v", input)
				}
			},
		},
		"a whole answer with a custom tool call": {
			play: script{Body: `{"id":"resp_1","object":"response","status":"completed","model":"` + engineModel + `","output":[{"id":"fc_1","type":"function_call","call_id":"call_1","name":"apply_patch","arguments":"{\"input\":\"p\"}","status":"completed"}],"usage":{"input_tokens":9,"output_tokens":5}}`},
			body: `{"model":"scripted.gguf","input":"add",` + patchTool + `}`,
			check: func(t *testing.T, got responseAnswer, _ []map[string]any) {
				if !strings.Contains(got.raw, `{"call_id":"call_1","id":"fc_1","input":"p","name":"apply_patch","status":"completed","type":"custom_tool_call"}`) {
					t.Fatalf("got %s", got.raw)
				}
			},
		},
		"a tool choice naming a custom tool": {
			play: script{Events: joined(responseStart(), textEvents("hi"), []string{finished})},
			body: opening + `"hi",` + patchTool + `,"tool_choice":{"type":"custom","name":"apply_patch"}}`, want: responseAnswer{text: "hi", ended: "response.completed"},
			check: func(t *testing.T, _ responseAnswer, sent []map[string]any) {
				if !reflect.DeepEqual(sent[0]["tool_choice"], map[string]any{"type": "function", "function": map[string]any{"name": "apply_patch"}}) {
					t.Fatalf("the engine was sent %v", sent[0]["tool_choice"])
				}
			},
		},
		"more output than is allowed": {
			play: script{Events: joined(responseStart(), textEvents("hi"), []string{finished})},
			body: opening + `"hi","max_output_tokens":32000}`, want: responseAnswer{text: "hi", ended: "response.completed"},
			check: func(t *testing.T, got responseAnswer, sent []map[string]any) {
				if sent[0]["max_output_tokens"] != float64(4096) || sent[0]["max_tokens"] != nil || got.header.Get("Tessera-Max-Tokens") != "4096" {
					t.Fatalf("the engine was sent %v, the client was told %q", sent[0], got.header.Get("Tessera-Max-Tokens"))
				}
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			got := readResponse(t, cluster.send(t.Context(), t, test.play, responsesPath, test.body))
			if got.status != max(test.status, 200) {
				t.Fatalf("status %d: %.400s", got.status, got.raw)
			}
			if strings.Contains(got.raw, engineModel) || strings.Contains(got.raw, "predicted_ms") || strings.Contains(got.raw, "forward request") {
				t.Errorf("engine details reached the client: %.400s", got.raw)
			}
			if test.want.ended != "" {
				test.want.status, test.want.header, test.want.raw, test.want.types = got.status, got.header, got.raw, got.types
				if test.want.calls == nil {
					test.want.calls = map[string][2]string{}
				}
				if !reflect.DeepEqual(got, test.want) {
					t.Fatalf("got text %q, reasoning %q, calls %.300v, ended %q (%q), message %q", got.text, got.reasoning, got.calls, got.ended, got.reason, got.message)
				}
			}
			if test.check != nil {
				_, sent := cluster.asked(t)
				test.check(t, got, sent)
			}
		})
	}

	for name, test := range map[string]struct {
		body string
		says string
	}{
		"a stored earlier response":      {opening + `"hi","previous_response_id":"resp_9"}`, "previous_response_id needs responses kept on the server"},
		"a stored conversation":          {opening + `"hi","conversation":"conv_1"}`, "conversation needs responses kept on the server"},
		"a stored prompt":                {opening + `"hi","prompt":{"id":"pmpt_1"}}`, "prompt needs responses kept on the server"},
		"a background response":          {opening + `"hi","background":true}`, "background responses are not supported"},
		"an item that points elsewhere":  {opening + `[{"type":"message","role":"user","content":"go"},{"type":"item_reference","id":"msg_7"}]}`, `input[1] has type \"item_reference\"`},
		"a computer action":              {opening + `[{"type":"computer_call_output","call_id":"c1","output":{}}]}`, `input[0] has type \"computer_call_output\"`},
		"a custom call without text":     {opening + `[{"type":"custom_tool_call","call_id":"c1","name":"apply_patch"}]}`, "input[0].input must be text"},
		"a custom result without a call": {opening + `[{"type":"custom_tool_call_output","output":"ok"}]}`, "input[0].call_id is required"},
		"an unknown role":                {opening + `[{"type":"message","role":"robot","content":"go"}]}`, "input[0].role must be one of"},
		"no input":                       {opening + `[]}`, "input must be text or a list"},
		"empty text":                     {opening + `""}`, "input must not be empty"},
		"an unknown field":               {opening + `"hi","logprobs":true}`, `unknown field \"logprobs\"`},
		"a tool choice for a lost tool":  {opening + `"hi","tools":[{"type":"web_search"}],"tool_choice":{"type":"function","name":"web_search"}}`, "not among the function tools"},
		"a required tool and no tools":   {opening + `"hi","tool_choice":"required"}`, "no function tools were sent"},
		"a stream that is not a switch":  {`{"model":"scripted.gguf","input":"hi","stream":"yes"}`, "stream must be true or false"},
	} {
		t.Run(name, func(t *testing.T) {
			got := readResponse(t, cluster.send(t.Context(), t, script{}, responsesPath, test.body))
			if _, sent := cluster.asked(t); got.status != http.StatusBadRequest || len(sent) != 0 || !strings.Contains(got.raw, test.says) || !strings.Contains(got.raw, `"type":"invalid_request_error"`) {
				t.Fatalf("status %d, engine asked %d times: %s", got.status, len(sent), got.raw)
			}
		})
	}

	t.Run("a client that leaves", func(t *testing.T) {
		ctx, leave := context.WithCancel(t.Context())
		response := cluster.send(ctx, t, script{Events: joined(responseStart(), callEvents(0, "1", "exec_command", `{"a`)[:2]), Hang: true}, responsesPath, ask)
		if _, err := io.ReadFull(response.Body, make([]byte, 20)); err != nil {
			t.Fatal(err)
		}
		leave()
		response.Body.Close()
		deadline := time.Now().Add(10 * time.Second)
		for {
			if _, err := os.Stat(filepath.Join(cluster.directory, "cancelled")); err == nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("the engine kept working after the client left")
			}
			time.Sleep(10 * time.Millisecond)
		}
		awaitWorker(t, cluster.address, "codex", "free again", scriptedIdle)
	})

	cluster.stop(t)
}

func decodeNumbers(t *testing.T, text string, value any) {
	t.Helper()
	if err := json.Unmarshal([]byte(text), value); err != nil {
		t.Fatal(err)
	}
}

func TestEngineWithoutResponses(t *testing.T) {
	cluster := startScriptedCluster(t, "older", "no-responses")
	started := time.Now()
	got := readResponse(t, cluster.send(t.Context(), t, script{}, responsesPath, `{"model":"scripted.gguf","input":"hi","stream":true}`))
	if _, sent := cluster.asked(t); got.status != http.StatusNotImplemented || len(sent) != 0 || !strings.Contains(got.raw, "update llama.cpp") || time.Since(started) > 2*time.Second {
		t.Fatalf("status %d after %v, engine asked %d times: %s", got.status, time.Since(started), len(sent), got.raw)
	}
	chat := readResponse(t, cluster.send(t.Context(), t, script{Events: []string{chatEvent(`{"content":"ok"}`, "")}}, "/v1/chat/completions", `{"model":"scripted.gguf","messages":[{"role":"user","content":"hi"}]}`))
	if chat.status != http.StatusOK {
		t.Fatalf("chat on the same worker got %d: %s", chat.status, chat.raw)
	}

	newer := t.TempDir()
	newerWorker := startScriptedWorker(t, cluster.address, "newer", newer)
	play := `{"events":` + mustJSON(joined(responseStart(), textEvents("hi"), []string{responseEnd("completed", 1)})) + `}`
	if err := os.WriteFile(filepath.Join(newer, "script.json"), []byte(play), 0o600); err != nil {
		t.Fatal(err)
	}
	for i := range 8 {
		got := readResponse(t, cluster.send(t.Context(), t, script{}, responsesPath, `{"model":"scripted.gguf","input":"hi","stream":true}`))
		if got.status != http.StatusOK || got.header.Get("Tessera-Worker") != "newer" || got.ended != "response.completed" {
			t.Fatalf("request %d went to %q and got %d: %s", i, got.header.Get("Tessera-Worker"), got.status, got.raw)
		}
	}
	newerWorker.signal(t, syscall.SIGTERM)
	newerWorker.expectExit(t, 0)
	cluster.stop(t)
}
