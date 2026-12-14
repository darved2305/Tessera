package replay

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

func trace(t *testing.T, shape Shape) []Turn {
	t.Helper()
	turns, err := Generate(shape, 7)
	if err != nil {
		t.Fatal(err)
	}
	return turns
}

func TestGeneratedTracesRepeatAndReadBack(t *testing.T) {
	shape := Shape{Sessions: 4, Turns: 3, Every: time.Second, Pause: time.Second, SystemWords: 5, TurnWords: 5, Tokens: 5}
	turns := trace(t, shape)
	if len(turns) != 12 || !reflect.DeepEqual(turns, trace(t, shape)) {
		t.Fatal("the same seed gave another trace")
	}
	var text bytes.Buffer
	for _, turn := range turns {
		json.NewEncoder(&text).Encode(turn)
	}
	if again, err := ReadTrace(&text); err != nil || !reflect.DeepEqual(again, turns) {
		t.Fatalf("the trace read back differently: %v", err)
	}
	if !reflect.DeepEqual(turns[2].Messages[:len(turns[1].Messages)], turns[1].Messages) {
		t.Fatal("a turn does not continue the one before it")
	}
	if _, err := Generate(Shape{}, 1); err == nil {
		t.Fatal("an empty shape was accepted")
	}
	turn := `{"id":"a","session":"s","messages":[{"role":"user","content":"x"}],"max_tokens":1}`
	for name, input := range map[string]string{
		"empty": "", "repeated": turn + turn, "no messages": `{"id":"a","session":"s","max_tokens":1}`, "cut": turn[:30],
		"late start": turn + strings.Replace(turn, `"a"`, `"b","at_ms":5`, 1), "first pause": strings.Replace(turn, `"a"`, `"a","pause_ms":5`, 1),
	} {
		if _, err := ReadTrace(strings.NewReader(input)); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
}

const good = `data: {"choices":[{"delta":{"role":"assistant","content":""}}]}

data: {"choices":[{"delta":{"content":" \n"}}]}

`

func server(t *testing.T, wait time.Duration) (*httptest.Server, func() []string) {
	var mu sync.Mutex
	var openings []string
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Model    string
			Messages []Message
		}
		json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		openings = append(openings, body.Messages[0].Content[:13])
		mu.Unlock()
		send := func(text string) { fmt.Fprint(w, text); w.(http.Flusher).Flush() }
		switch body.Model {
		case "refuses":
			http.Error(w, "busy", http.StatusTooManyRequests)
			return
		case "drops":
			panic(http.ErrAbortHandler)
		}
		send(good)
		time.Sleep(wait)
		send(`data: {"choices":[{"delta":{"content":"hi"}}]}` + "\n\n")
		switch body.Model {
		case "cut":
			return
		case "no reason":
			send("data: [DONE]\n\n")
			return
		case "fails":
			send(`data: {"error":{"message":"lost"}}` + "\n\n")
			return
		case "damaged":
			send("data: {\n\n")
			return
		}
		time.Sleep(wait)
		send(`data: {"choices":[{"delta":{"content":" there"},"finish_reason":"stop"}]}` + "\n\n")
		send(`data: {"choices":[],"usage":{"prompt_tokens":9,"completion_tokens":2,"prompt_tokens_details":{"cached_tokens":4}}}` + "\n\ndata: [DONE]\n\n")
	}))
	t.Cleanup(s.Close)
	return s, func() []string { mu.Lock(); defer mu.Unlock(); return slices.Clone(openings) }
}

func replayAll(t *testing.T, target Target, block int, turns []Turn) []Record {
	t.Helper()
	var records []Record
	if err := Run(t.Context(), http.DefaultClient, target, block, turns, func(r Record) error { records = append(records, r); return nil }); err != nil {
		t.Fatal(err)
	}
	return records
}

func TestEveryEndingIsToldApart(t *testing.T) {
	s, _ := server(t, 20*time.Millisecond)
	turns := trace(t, Shape{Sessions: 3, Turns: 2, SystemWords: 5, TurnWords: 5, Tokens: 5})
	for model, want := range map[string]string{"works": Completed, "refuses": Refused, "drops": Unreachable,
		"cut": Interrupted, "no reason": Interrupted, "fails": Interrupted, "damaged": Interrupted} {
		records := replayAll(t, Target{Name: "x", URL: s.URL, Model: model}, 1, turns)
		if err := Check(turns, []string{"x"}, 1, records); err != nil {
			t.Fatalf("%s: %v", model, err)
		}
		for _, r := range records {
			if r.End != want || (want == Completed) != (r.Error == "") {
				t.Errorf("%s: got %+v", model, r)
			}
			if model == "fails" && !strings.Contains(r.Error, "lost") {
				t.Errorf("the server's own reason was not kept: %+v", r)
			}
			if want == Completed && (r.FirstTextMS < 20 || r.LongestGapMS < 20 || r.TotalMS < 40 || r.TotalMS > 1000 ||
				r.PromptTokens != 9 || r.CachedTokens != 4 || r.GeneratedTokens != 2) {
				t.Errorf("measured %+v", r)
			}
		}
	}
}

func TestArrivalsFollowThePlanAndNotTheServer(t *testing.T) {
	s, openings := server(t, 100*time.Millisecond)
	message := []Message{{"user", "hello"}}
	var turns []Turn
	for i := range 4 {
		turns = append(turns, Turn{ID: fmt.Sprint(i), Session: fmt.Sprint(i), AtMS: int64(50 * i), Messages: message, MaxTokens: 1})
	}
	turns[3].AtMS = 400
	turns = append(turns, Turn{ID: "next", Session: "0", PauseMS: 100, Messages: message, MaxTokens: 1})
	started := time.Now()
	records := replayAll(t, Target{Name: "x", URL: s.URL, Model: "works"}, 1, turns)
	if took := time.Since(started); took < 600*time.Millisecond || took > 900*time.Millisecond {
		t.Fatalf("the replay took %v", took)
	}
	for _, r := range records {
		if r.LateMS < 0 || r.LateMS > 100 {
			t.Errorf("%s was sent %.0f ms late", r.ID, r.LateMS)
		}
	}
	replayAll(t, Target{Name: "x", URL: s.URL, Model: "works"}, 2, turns)
	seen := openings()
	slices.Sort(seen)
	if seen = slices.Compact(seen); len(seen) != 2 {
		t.Fatalf("two runs opened their prompts in %d ways", len(seen))
	}
}

func TestCheckFindsEveryKindOfMistake(t *testing.T) {
	turns := trace(t, Shape{Sessions: 2, Turns: 2, SystemWords: 5, TurnWords: 5, Tokens: 5})
	results := func() []Record {
		var records []Record
		for block := 1; block <= 2; block++ {
			for _, target := range []string{"a", "b"} {
				for _, turn := range turns {
					records = append(records, Record{Block: block, Target: target, ID: turn.ID, End: Completed, FirstTextMS: 1, TotalMS: 2, GeneratedTokens: 1})
				}
			}
		}
		return records
	}
	if err := Check(turns, []string{"a", "b"}, 2, results()); err != nil {
		t.Fatal(err)
	}
	for name, spoil := range map[string]func([]Record) []Record{
		"a duplicate":        func(r []Record) []Record { return append(r, r[3]) },
		"a missing request":  func(r []Record) []Record { return r[1:] },
		"one for another":    func(r []Record) []Record { r[0] = r[1]; return r },
		"a foreign request":  func(r []Record) []Record { return append(r, Record{Block: 1, Target: "a", ID: "z", End: Refused}) },
		"a foreign target":   func(r []Record) []Record { r[0].Target = "c"; return append(r, firstOf(r[1], turns)) },
		"another block":      func(r []Record) []Record { extra := r[0]; extra.Block = 3; return append(r, extra) },
		"no ending":          func(r []Record) []Record { r[0].End = ""; return r },
		"text after the end": func(r []Record) []Record { r[0].FirstTextMS = 3; return r },
		"an unmeasured text": func(r []Record) []Record { r[0].FirstTextMS = 0; return r },
	} {
		if err := Check(turns, []string{"a", "b"}, 2, spoil(results())); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
}

func firstOf(like Record, turns []Turn) Record {
	like.ID = turns[0].ID
	return like
}

func TestCompareFindsAKnownDifference(t *testing.T) {
	var records []Record
	for block := 1; block <= 4; block++ {
		for id := range 50 {
			first := float64(100*block + id)
			records = append(records, Record{Block: block, Target: "a", ID: fmt.Sprint(id), End: Completed, FirstTextMS: first, TotalMS: first},
				Record{Block: block, Target: "b", ID: fmt.Sprint(id), End: Completed, FirstTextMS: first + 5, TotalMS: first + 5},
				Record{Block: block, Target: "same", ID: fmt.Sprint(id), End: Completed, FirstTextMS: first + float64(id%3-1), TotalMS: first})
		}
	}
	records[1].End, records[1].FirstTextMS = Interrupted, 0
	got, err := Compare([]string{"a", "b", "same"}, 4, records)
	if err != nil {
		t.Fatal(err)
	}
	if b := got[0]; b.Extra != 5 || b.Low != 5 || b.High != 5 || b.Pairs != 199 || b.Extra95 < 4.5 || b.Extra95 > 5.5 {
		t.Errorf("a 5 ms difference was reported as %+v", b)
	}
	if same := got[1]; same.Extra != 0 || same.Low > 0 || same.High < 0 {
		t.Errorf("no difference was reported as %+v", same)
	}
	if _, err := Compare([]string{"a", "b"}, 1, nil); err == nil {
		t.Error("one block gave an interval")
	}
	if _, err := Compare([]string{"a", "gone"}, 4, records); err == nil {
		t.Error("a target that completed nothing was compared")
	}
	s := Summarize([]string{"b"}, records)[0]
	if s.Offered != 200 || s.Completed != 199 || s.Interrupted != 1 {
		t.Errorf("got %+v", s)
	}
}

func TestOutageIsTimedAndAlwaysMended(t *testing.T) {
	s, _ := server(t, 0)
	turns := trace(t, Shape{Sessions: 6, Turns: 1, SystemWords: 5, TurnWords: 5, Tokens: 5})
	for i := range turns {
		turns[i].AtMS = int64(i) * 100
	}
	notes := filepath.Join(t.TempDir(), "notes")
	note := func(word string) []string { return []string{"sh", "-c", "echo " + word + " >> " + notes} }
	target := Target{Name: "x", URL: s.URL, Model: "m", Break: note("break"), Mend: note("mend"), BrokenWorker: "w"}
	outage := Outage{After: 150 * time.Millisecond, For: 200 * time.Millisecond}
	noted := func(want string) {
		t.Helper()
		content, _ := os.ReadFile(notes)
		if got := strings.Join(strings.Fields(string(content)), " "); got != want {
			t.Fatalf("ran %q, want %q", got, want)
		}
		os.Remove(notes)
	}
	var records []Record
	save := func(r Record) error { records = append(records, r); return nil }
	broken, err := RunBroken(t.Context(), http.DefaultClient, target, 1, turns, outage, save)
	if err != nil || len(records) != 6 || broken.BreakMS < 150 || broken.MendMS < broken.BrokenMS+200 || broken.LastEndMS < 500 || broken.Block != 1 || broken.Target != "x" || broken.Worker != "w" {
		t.Fatalf("%v: %+v with %d records", err, broken, len(records))
	}
	if err := CheckBreaks([]string{"x"}, 1, []Broken{broken}); err != nil {
		t.Fatal(err)
	}
	for _, r := range records {
		if number := slices.IndexFunc(turns, func(turn Turn) bool { return turn.ID == r.ID }); r.SentMS < float64(turns[number].AtMS) || r.SentMS > float64(turns[number].AtMS)+90 {
			t.Errorf("%s was sent at %.0f ms", r.ID, r.SentMS)
		}
	}
	noted("break mend")

	failing := errors.New("disk full")
	if _, err := RunBroken(t.Context(), http.DefaultClient, target, 1, turns, outage, func(r Record) error {
		if r.SentMS > 190 {
			return failing
		}
		return nil
	}); !errors.Is(err, failing) {
		t.Fatalf("got %v", err)
	}
	noted("break mend")

	bad := target
	bad.Break = []string{"sh", "-c", "echo no such worker; exit 3"}
	if _, err := RunBroken(t.Context(), http.DefaultClient, bad, 1, turns, outage, save); err == nil || !strings.Contains(err.Error(), "no such worker") {
		t.Fatalf("got %v", err)
	}
	noted("mend")
	bad.Mend = []string{"sh", "-c", "echo still broken; exit 3"}
	if _, err := RunBroken(t.Context(), http.DefaultClient, bad, 1, turns, outage, save); err == nil || !strings.Contains(err.Error(), "no such worker") || !strings.Contains(err.Error(), "still broken") {
		t.Fatalf("got %v", err)
	}
	noted("")
	bad = target
	bad.Mend = []string{"sh", "-c", "echo still broken; exit 3"}
	if _, err := RunBroken(t.Context(), http.DefaultClient, bad, 1, turns, outage, save); err == nil || !strings.Contains(err.Error(), "still broken") {
		t.Fatalf("got %v", err)
	}
	noted("break")
	if _, err := RunBroken(t.Context(), http.DefaultClient, target, 1, turns, Outage{After: time.Second, For: time.Millisecond}, save); err == nil || !strings.Contains(err.Error(), "before it was broken") {
		t.Fatalf("got %v", err)
	}
	noted("break mend")
	bad.Mend = nil
	if _, err := RunBroken(t.Context(), http.DefaultClient, bad, 1, turns, outage, save); err == nil {
		t.Fatal("a target without a mend command was broken")
	}
	noted("")
}

func TestDuringCountsOnlyRequestsInTheOutage(t *testing.T) {
	breaks := []Broken{
		{Block: 1, Target: "a", Worker: "w", BreakMS: 1000, BrokenMS: 1010, MendMS: 2000, MendedMS: 2500},
		{Block: 2, Target: "a", Worker: "w", BreakMS: 1100, BrokenMS: 1110, MendMS: 2100, MendedMS: 2900},
		{Block: 1, Target: "b", Worker: "w", BreakMS: 5000, BrokenMS: 5010, MendMS: 6000, MendedMS: 6001},
	}
	at := func(block int, target, end string, sent, total, first float64) Record {
		return Record{Block: block, Target: target, ID: "r", End: end, SentMS: sent, TotalMS: total, FirstTextMS: first}
	}
	records := []Record{
		at(1, "a", Completed, 100, 899, 7000),
		at(1, "a", Completed, 100, 901, 30),
		at(1, "a", Interrupted, 1500, 20, 0),
		at(1, "a", Refused, 1999, 900, 0),
		at(1, "a", Completed, 2001, 10, 8000),
		at(2, "a", Completed, 1050, 49, 9000),
		at(2, "a", Completed, 1050, 2000, 50),
		at(2, "a", Unreachable, 2099, 1, 0),
		at(1, "b", Completed, 1500, 20, 9000),
	}
	for _, later := range []struct {
		target, worker, end string
		block               int
		sent                float64
	}{{"a", "w", Completed, 1, 2400}, {"a", "w", Completed, 1, 2300}, {"a", "other", Completed, 1, 2010}, {"a", "w", Refused, 1, 2020}, {"a", "w", Completed, 2, 2150}, {"b", "w", Completed, 1, 5999}} {
		r := at(later.block, later.target, later.end, later.sent, 10, 5)
		r.Worker = later.worker
		if later.target == "b" {
			r.SentMS, r.TotalMS = 100, 1
		}
		records = append(records, r)
	}
	got := During([]string{"a", "b"}, breaks, records)
	want := []Hurt{
		{Target: "a", Blocks: 2, During: 5, Completed: 2, Refused: 1, Interrupted: 1, Unreachable: 1, First50: 30, First95: 50, FirstWorst: 50, Returned: 2, SlowestReturn: 300},
		{Target: "b", Blocks: 1},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v", got)
	}
	names := []string{"a", "b"}
	whole := append(slices.Clone(breaks), Broken{Block: 2, Target: "b", BreakMS: 1, BrokenMS: 1, MendMS: 2, MendedMS: 2})
	if err := CheckBreaks(names, 2, whole); err != nil {
		t.Fatal(err)
	}
	backwards := slices.Clone(whole)
	backwards[0].MendMS = 900
	repeated := slices.Clone(whole)
	repeated[3] = repeated[2]
	stranger := slices.Clone(whole)
	stranger[0].Target = "c"
	for name, spoiled := range map[string][]Broken{"missing": breaks, "backwards": backwards, "repeated": repeated, "a stranger": stranger} {
		if CheckBreaks(names, 2, spoiled) == nil {
			t.Errorf("%s was accepted", name)
		}
	}
}

func TestQuantile(t *testing.T) {
	values := []float64{4, 1, 3, 2}
	for share, want := range map[float64]float64{0: 1, 0.25: 1, 0.5: 2, 0.75: 3, 0.95: 4, 1: 4} {
		if got := quantile(values, share); got != want {
			t.Errorf("quantile %v is %v, want %v", share, got, want)
		}
	}
	if quantile(nil, 0.5) != 0 {
		t.Error("no values")
	}
}
