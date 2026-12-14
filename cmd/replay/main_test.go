package main

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
)

func TestReplayFromTraceToReport(t *testing.T) {
	var asked atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked.Add(1)
		if r.Header.Get("Authorization") != "Bearer secret-key" {
			http.Error(w, "no key", http.StatusUnauthorized)
			return
		}
		fmt.Fprint(w, `data: {"choices":[{"delta":{"content":"hi"},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
	}))
	defer server.Close()
	directory := t.TempDir()
	write := func(name, content string) string {
		path := filepath.Join(directory, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	var trace bytes.Buffer
	if err := execute(t.Context(), []string{"generate", "--sessions", "3", "--turns", "2", "--every", "5ms", "--pause", "5ms"}, &trace, io.Discard); err != nil {
		t.Fatal(err)
	}
	key := write("key", "secret-key\n")
	target := func(name, key string) string {
		return fmt.Sprintf(`{"name":%q,"url":%q,"model":"m","key_file":%q}`, name, server.URL, key)
	}
	run := func(targets, results string) (string, error) {
		var report bytes.Buffer
		err := execute(t.Context(), []string{"run", "--trace", write("trace.jsonl", trace.String()), "--targets", write("targets.json", targets),
			"--results", filepath.Join(directory, results), "--blocks", "2", "--warmup", "4"}, &report, io.Discard)
		return report.String(), err
	}
	report, err := run("["+target("one", key)+","+target("two", key)+"]", "results.jsonl")
	if err != nil || !strings.Contains(report, "6 requests to each target in each of 2 blocks. Every one is accounted for.") ||
		!strings.Contains(report, "two against one, the same 12 requests") {
		t.Fatalf("%v: %s", err, report)
	}
	if got := asked.Load(); got != 2*(4+2*6) {
		t.Fatalf("the server was asked %d times", got)
	}
	content, err := os.ReadFile(filepath.Join(directory, "results.jsonl"))
	if err != nil || strings.Contains(string(content), "secret-key") || strings.Contains(string(content), key) {
		t.Fatalf("the results hold the key or where it is kept: %v", err)
	}
	if _, err := run("["+target("one", key)+"]", "results.jsonl"); err == nil {
		t.Fatal("earlier results were overwritten")
	}

	lines := strings.SplitAfter(strings.TrimSpace(string(content)), "\n")
	last := lines[len(lines)-1]
	for name, spoiled := range map[string]string{
		"a repeated request": string(content) + last + "\n",
		"a missing request":  strings.Join(lines[:len(lines)-1], ""),
		"a cut line":         string(content[:len(content)-9]),
	} {
		if err := execute(t.Context(), []string{"report", "--results", write("spoiled.jsonl", spoiled)}, io.Discard, io.Discard); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
	breakable := `[{"name":"one","url":"` + server.URL + `","model":"m","key_file":"` + key + `","break":["sh","-c","true secret-place"],"mend":["true"],"broken_worker":"w"}]`
	outage := func(targets, results string, flags ...string) (string, error) {
		var report bytes.Buffer
		err := execute(t.Context(), append([]string{"run", "--trace", write("trace.jsonl", trace.String()), "--targets", write("targets.json", targets),
			"--results", filepath.Join(directory, results)}, flags...), &report, io.Discard)
		return report.String(), err
	}
	if report, err := outage(breakable, "broken.jsonl", "--outage", "10ms"); err != nil || !strings.Contains(report, "under way at some point between the break") {
		t.Fatalf("%v: %s", err, report)
	}
	content, err = os.ReadFile(filepath.Join(directory, "broken.jsonl"))
	if err != nil || strings.Contains(string(content), "secret-place") {
		t.Fatalf("the results hold the commands: %v", err)
	}
	lines = strings.SplitAfter(strings.TrimSpace(string(content)), "\n")
	if !strings.Contains(lines[len(lines)-1], `"broken"`) {
		t.Fatalf("the last line is %s", lines[len(lines)-1])
	}
	if err := execute(t.Context(), []string{"report", "--results", write("spoiled.jsonl", strings.Join(lines[:len(lines)-1], ""))}, io.Discard, io.Discard); err == nil {
		t.Error("a missing outage was accepted")
	}
	none := slices.DeleteFunc(slices.Clone(lines), func(line string) bool { return strings.Contains(line, `"broken"`) })
	if err := execute(t.Context(), []string{"report", "--results", write("spoiled.jsonl", strings.Join(none, ""))}, io.Discard, io.Discard); err == nil {
		t.Error("results without any outage were accepted")
	}
	if _, err := outage("["+target("one", key)+"]", "no-commands.jsonl", "--outage", "10ms"); err == nil {
		t.Error("a target without commands was accepted for an outage")
	}
	if _, err := outage(breakable, "no-outage.jsonl", "--break-after", "10ms"); err == nil {
		t.Error("a break without an end was accepted")
	}
	for name, targets := range map[string]string{
		"a target that refuses": "[" + target("one", write("wrong", "x")) + "]",
		"the same name twice":   "[" + target("one", key) + "," + target("one", key) + "]",
		"no targets":            "[]",
		"a missing key":         "[" + target("one", filepath.Join(directory, "none")) + "]",
	} {
		if _, err := run(targets, strings.ReplaceAll(name, " ", "-")); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
}
