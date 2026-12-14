package replay

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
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
