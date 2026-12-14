package batch

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// answering gives every request a different answer, the way a coordinator
// that has forgotten earlier ones would.
func answering(t *testing.T, keys *[]string) http.Handler {
	count := 0
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count++
		*keys = append(*keys, r.Header.Get("Idempotency-Key"))
		w.Header().Set("Tessera-Model-Sha256", "f00d")
		fmt.Fprintf(w, `{"answer":%d}`, count)
	})
}

// complete runs every pending request and returns the keys it sent.
func complete(t *testing.T, path string, work []Item) []string {
	t.Helper()
	results, err := OpenResults(path, work)
	if err != nil {
		t.Fatal(err)
	}
	defer results.Close()
	var keys []string
	pending := results.Pending()
	got := run(t, answering(t, &keys), Config{Run: results.Run, Concurrency: 1}, pending)
	for _, item := range pending {
		for _, outcome := range got[item.CustomID] {
			if err := results.Record(outcome); err != nil {
				t.Fatal(err)
			}
		}
	}
	saved, err := results.Check()
	if err != nil || len(saved.Answered) != len(work) || len(saved.Failed) != 0 {
		t.Fatalf("after the run: %+v, %v", saved, err)
	}
	return keys
}

func read(t *testing.T, path string) []byte {
	t.Helper()
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return content
}

func write(t *testing.T, content []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "results.jsonl")
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestResumeAtEveryPlaceTheLastLineCanBeCut(t *testing.T) {
	work := items(t, 3)
	path := filepath.Join(t.TempDir(), "results.jsonl")
	complete(t, path, work)
	whole := read(t, path)
	start := bytes.LastIndexByte(whole[:len(whole)-1], '\n') + 1
	var last Outcome
	if err := json.Unmarshal(whole[start:], &last); err != nil {
		t.Fatal(err)
	}
	for cut := start; cut <= len(whole); cut++ {
		path := write(t, whole[:cut])
		keys := complete(t, path, work)
		// With only its newline missing, the last answer is whole.
		lost := cut < len(whole)-1
		if lost && len(keys) != 1 || !lost && len(keys) != 0 {
			t.Fatalf("cut at byte %d of %d: %d requests were sent again", cut-start, len(whole)-start, len(keys))
		}
		// The coordinator must be able to recognize the request it answered.
		if lost && keys[0] != (Config{Run: last.Run}).key(work[2]) {
			t.Fatalf("cut at byte %d: the request was sent again under another key", cut-start)
		}
		after := read(t, path)
		if !bytes.HasPrefix(after, whole[:start]) || bytes.Count(after, []byte("\n")) != 3 {
			t.Fatalf("cut at byte %d left:\n%s", cut-start, after)
		}
	}
}

func TestResumeFollowsTheRequestAndNotItsPlace(t *testing.T) {
	work := items(t, 20)
	path := filepath.Join(t.TempDir(), "results.jsonl")
	complete(t, path, work[:12])
	slices.Reverse(work)
	if keys := complete(t, path, work); len(keys) != 8 {
		t.Fatalf("%d requests were sent, want the 8 new ones", len(keys))
	}
	if keys := complete(t, path, work); len(keys) != 0 {
		t.Fatalf("%d requests were sent again", len(keys))
	}
}

func TestResultsThatDoNotFitAreRefusedUntouched(t *testing.T) {
	work := items(t, 3)
	path := filepath.Join(t.TempDir(), "results.jsonl")
	complete(t, path, work)
	whole := string(read(t, path))
	lines := strings.SplitAfter(strings.TrimSuffix(whole, "\n"), "\n")
	lines[2] += "\n"
	var older map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &older); err != nil {
		t.Fatal(err)
	}
	delete(older, "request_sha256")
	unbound, _ := json.Marshal(older)
	edited, err := Read(strings.NewReader(strings.Replace(line("q-000"), "hi", "ho", 1) + "\n" + line("q-001") + "\n" + line("q-002")))
	if err != nil {
		t.Fatal(err)
	}
	moved := slices.Clone(work)
	moved[1].URL = "/v1/messages"

	for name, test := range map[string]struct {
		content string
		work    []Item
		want    string
	}{
		"a changed body":            {whole, edited, "1 requests changed after they were answered (q-000)"},
		"a changed path":            {whole, moved, "1 requests changed after they were answered (q-001)"},
		"a request that is gone":    {whole, work[:2], "answers request q-002, which is not in this batch"},
		"the same answer twice":     {whole + lines[1], work, "line 4 answers request q-001 a second time"},
		"a second, cut answer":      {whole + strings.TrimSuffix(lines[1], "\n"), work, "line 4 answers request q-001 a second time"},
		"damage in the middle":      {lines[0] + lines[1][:40] + lines[2], work, "line 2: damaged"},
		"damage before a cut":       {lines[0][:40] + "\n" + lines[1][:40], work, "line 1: damaged"},
		"a conflict before a cut":   {lines[0] + lines[0] + lines[1][:40], work, "a second time"},
		"results of an older build": {string(unbound) + "\n", work, "does not say which request"},
		"the batch itself":          {line("q-000") + "\n", work, "not a batch result"},
		"notes without a newline":   {"remember the milk", work, "line 1: damaged"},
		"another unfinished JSON":   {`{"name":"unfin`, work, "line 1: damaged"},
		"a broken last line":        {lines[0] + `{"custom_id":"q-001",}`, work, "line 2: damaged"},
	} {
		path := write(t, []byte(test.content))
		if results, err := OpenResults(path, test.work); err == nil || !strings.Contains(err.Error(), test.want) {
			t.Errorf("%s: got %v, want %q", name, err, test.want)
			if err == nil {
				results.Close()
			}
		}
		if after := string(read(t, path)); after != test.content {
			t.Errorf("%s: the file was changed to\n%s", name, after)
		}
	}
	if _, err := OpenResults(t.TempDir(), work); err == nil {
		t.Error("a directory was accepted")
	}
	if _, err := OpenResults(os.DevNull, work); err == nil || !strings.Contains(err.Error(), "regular file") {
		t.Errorf("a device gave %v", err)
	}
}

// A refused request can be corrected, or dropped, and the batch resumed.
func TestAFailedRequestMayBeCorrected(t *testing.T) {
	work := items(t, 2)
	path := filepath.Join(t.TempDir(), "results.jsonl")
	results, err := OpenResults(path, work)
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range work {
		if err := results.Record(Outcome{CustomID: item.CustomID, Run: results.Run, Request: item.Fingerprint(),
			Response: &Response{StatusCode: 400, Body: json.RawMessage(`{}`)}}); err != nil {
			t.Fatal(err)
		}
	}
	saved, err := results.Check()
	if err != nil || len(saved.Failed) != 2 || len(saved.Answered) != 0 {
		t.Fatalf("got %+v, %v", saved, err)
	}
	results.Close()
	before := Config{Run: results.Run}.key(work[0])
	work[0].Body = json.RawMessage(`{"model":"m","messages":[]}`)
	if keys := complete(t, path, work[:1]); len(keys) != 1 || keys[0] == before {
		t.Fatalf("the corrected request was sent as %v, the refused one was %s", keys, before)
	}
}

func TestOneBatchAtATimeWritesResults(t *testing.T) {
	work := items(t, 2)
	path := filepath.Join(t.TempDir(), "results.jsonl")
	first, err := OpenResults(path, work)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := OpenResults(path, work); err == nil || !strings.Contains(err.Error(), "another batch") {
		t.Fatalf("a second batch got %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	second, err := OpenResults(path, work)
	if err != nil {
		t.Fatal(err)
	}
	second.Close()
}

func TestNothingIsWrittenAfterAFailedWrite(t *testing.T) {
	work := items(t, 1)
	path := filepath.Join(t.TempDir(), "results.jsonl")
	results, err := OpenResults(path, work)
	if err != nil {
		t.Fatal(err)
	}
	defer results.Close()
	readOnly, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer readOnly.Close()
	outcome := Outcome{CustomID: "q-000", Run: results.Run, Request: work[0].Fingerprint(), Error: &Failure{Code: "x"}}
	working := results.file
	results.file = readOnly
	if err := results.Record(outcome); err == nil {
		t.Fatal("the write did not fail")
	}
	results.file = working
	if err := results.Record(outcome); err == nil || len(read(t, path)) != 0 {
		t.Fatalf("a result was written after a failed one: %v", err)
	}
}

func TestRunsKeepTheirRequestsApart(t *testing.T) {
	work := items(t, 2)
	directory := t.TempDir()
	first := complete(t, filepath.Join(directory, "a.jsonl"), work)
	second := complete(t, filepath.Join(directory, "b.jsonl"), work)
	all := slices.Concat(first, second)
	slices.Sort(all)
	if len(slices.Compact(all)) != 4 {
		t.Fatalf("two batches shared keys: %v and %v", first, second)
	}
	// Asking the same thing under two IDs wants two answers.
	twin := work[0]
	twin.CustomID = "twin"
	if cfg := (Config{Run: "r"}); cfg.key(work[0]) == cfg.key(twin) {
		t.Fatal("two IDs with the same request share a key")
	}
	longest, err := Read(strings.NewReader(line(strings.Repeat("i", 255))))
	if err != nil {
		t.Fatal(err)
	}
	if key := (Config{Run: "r"}).key(longest[0]); len(key) > 255 {
		t.Fatalf("the key is %d bytes, over the API's limit", len(key))
	}
}

func TestSavedNamesEveryModelFileThatAnswered(t *testing.T) {
	work := items(t, 3)
	var text strings.Builder
	for i, digest := range []string{"aaa", "bbb", "aaa"} {
		line, _ := json.Marshal(Outcome{CustomID: work[i].CustomID, Run: "r", Request: work[i].Fingerprint(),
			Response: &Response{StatusCode: 200, Body: json.RawMessage(`{}`), ModelSHA256: digest}})
		fmt.Fprintln(&text, string(line))
	}
	saved, err := check(strings.NewReader(text.String()), work)
	if err != nil || !slices.Equal(saved.Models["m"], []string{"aaa", "bbb"}) {
		t.Fatalf("got %+v, %v", saved, err)
	}
	if _, err := check(io.MultiReader(strings.NewReader(text.String()), failing{}), work); err == nil {
		t.Fatal("a read error was ignored")
	}
}

type failing struct{}

func (failing) Read([]byte) (int, error) { return 0, fmt.Errorf("disk gone") }
