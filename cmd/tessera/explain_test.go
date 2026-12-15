package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
)

func TestExplainReport(t *testing.T) {
	now := time.Date(2026, 12, 15, 10, 0, 0, 0, time.Local)
	turns := []*tesserav1.Turn{
		{AgeMs: 60_000, Conversation: 1, Number: 1, WorkerId: "mac", PromptTokens: 12_000, PromptMs: 9000},
		{AgeMs: 30_000, Conversation: 1, Number: 2, WorkerId: "mac", PromptTokens: 12_100, CachedPromptTokens: 12_050},
		{AgeMs: 2_000, Conversation: 1, Number: 3, WorkerId: "mac", PromptTokens: 12_200, RereadTokens: 12_090, RereadMs: 8_940, Cause: tesserav1.Cause_CAUSE_SYSTEM, ChangedFields: []string{"system[0]"}},
		{AgeMs: 1_000, Conversation: 1, Number: 4, WorkerId: "mac", PromptTokens: 12_300, RereadTokens: 300, RereadMs: 260, Cause: tesserav1.Cause(99)},
	}
	print := func(turns []*tesserav1.Turn, all bool) string {
		t.Helper()
		var out strings.Builder
		if err := printTurns(&out, turns, all, now); err != nil {
			t.Fatal(err)
		}
		return out.String()
	}
	slow := print(turns, false)
	for _, want := range []string{"09:59:58  1.3", "~12090", "8.9 s", "the system prompt changed (system[0])", "2 of 3 follow-ups read old text again, about 9.2 s in total",
		"CLAUDE_CODE_ATTRIBUTION_HEADER=0", "unknown: 1 time, 0.3 s"} {
		if !strings.Contains(slow, want) {
			t.Errorf("%q is missing from\n%s", want, slow)
		}
	}
	if strings.Contains(slow, "1.2") || strings.Index(slow, "the system prompt changed: ") > strings.Index(slow, "unknown: ") {
		t.Errorf("turns that were fine are shown, or the costliest cause is not first\n%s", slow)
	}
	if all := print(turns, true); !strings.Contains(all, "first turn") || !strings.Contains(all, "1.2 ") {
		t.Errorf("--all hides turns\n%s", all)
	}
	if fine := print(turns[:2], false); fine != "No text was read again in 1 follow-up.\n" {
		t.Errorf("got %q", fine)
	}
	if none := print(nil, false); none != "No requests have been answered yet.\n" {
		t.Errorf("got %q", none)
	}
}

func TestEveryCauseHasAnExplanation(t *testing.T) {
	for number, name := range tesserav1.Cause_name {
		if _, found := reasons[tesserav1.Cause(number)]; !found && number != 0 {
			t.Errorf("%s has no explanation", name)
		}
	}
}

func TestExplainNamesWhatMadeAFollowUpSlow(t *testing.T) {
	var logs syncBuffer
	coordinator, address := startCoordinator(t, "127.0.0.1:0")
	directory := t.TempDir()
	write := func(name, content string, mode os.FileMode) string {
		path := filepath.Join(directory, name)
		if err := os.WriteFile(path, []byte(content), mode); err != nil {
			t.Fatal(err)
		}
		return path
	}
	engine := write("engine", fmt.Sprintf("#!/bin/sh\n%s='%s' exec '%s' \"$@\"\n", scriptedEngine, directory, os.Args[0]), 0o700)
	worker := startProcess(t, &logs, "join", "--coordinator", address, "--token-file", workerToken(t, address, "scripted"), "--id", "scripted",
		"--engine", engine, "--model", write("scripted.gguf", "weights", 0o600), "--save-conversations=false")
	awaitWorker(t, address, "scripted", "available", func(worker *tesserav1.Worker) bool { return worker != nil && worker.Available })
	key, err := os.ReadFile(stateOf(address) + "/api.key")
	if err != nil {
		t.Fatal(err)
	}
	api, _ := apiAddresses.Load(address)
	ask := func(system string, reused int, messages ...any) {
		t.Helper()
		counters := fmt.Sprintf(`{"object":"chat.completion","choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"timings":{"cache_n":%d,"prompt_n":%d,"prompt_ms":2000,"prompt_per_second":500,"predicted_n":1,"predicted_ms":1}}`, reused, 1000-reused)
		play, _ := json.Marshal(script{Body: counters})
		write("script.json", string(play), 0o600)
		body, _ := json.Marshal(map[string]any{"model": "scripted.gguf", "top_p": 1, "messages": append([]any{map[string]any{"role": "system", "content": system}}, messages...)})
		request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+api.(string)+"/v1/chat/completions", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(key)))
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		response.Body.Close()
		if response.StatusCode != http.StatusOK {
			t.Fatalf("got status %d", response.StatusCode)
		}
	}
	explain := func(args ...string) string {
		t.Helper()
		out, err := tesseraCommand(t, append([]string{"explain", "--coordinator", address, "--token-file", stateOf(address) + "/admin.token"}, args...)...).CombinedOutput()
		if err != nil {
			t.Fatalf("%v: %s", err, out)
		}
		return string(out)
	}
	if out := explain(); !strings.Contains(out, "No requests") {
		t.Fatalf("got %s", out)
	}
	message := func(role, text string) any { return map[string]any{"role": role, "content": text} }
	rules := "SECRET " + strings.Repeat("rule ", 300)
	history := []any{message("user", "SECRET one"), message("assistant", "ok"), message("user", "two")}
	ask(rules, 0, history[0])
	ask(rules, 990, history...)
	if out := explain(); !strings.Contains(out, "No text was read again in 1 follow-up.") {
		t.Fatalf("got %s", out)
	}
	history = append(history, message("assistant", "ok"), message("user", "three"))
	ask(rules, 10, history...)
	history = append(history, message("assistant", "ok"), message("user", "four"))
	ask("now 12:01 "+rules, 0, history...)
	out := explain()
	for _, want := range []string{"1.3 ", "the engine could not reuse a matching prompt", "1.4 ", "the system prompt changed (messages[0])", "2 of 3 follow-ups"} {
		if !strings.Contains(out, want) {
			t.Errorf("%q is missing from\n%s", want, out)
		}
	}
	if all := out + explain("--json") + logs.String(); strings.Contains(all, "SECRET") {
		t.Error("the report or the log shows part of a prompt")
	}
	worker.signal(t, syscall.SIGTERM)
	worker.expectExit(t, 0)
	coordinator.signal(t, syscall.SIGTERM)
	coordinator.expectExit(t, 0)
}
