package replay

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func pretend(t *testing.T, speed Speed) Target {
	t.Helper()
	engine, err := NewEngine(speed, "/models/m.gguf", "")
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(engine.Handler())
	go engine.Run(t.Context())
	t.Cleanup(server.Close)
	return Target{Name: "pretend", URL: server.URL, Model: "m.gguf"}
}

func said(words int, extra ...string) Turn {
	turn := Turn{ID: "x", Session: "x", MaxTokens: 10, Messages: []Message{{"user", strings.Repeat("word ", words)}}}
	for _, text := range extra {
		turn.Messages = append(turn.Messages, Message{"user", text})
	}
	return turn
}

func near(t *testing.T, what string, got, want float64) {
	t.Helper()
	if got < want*0.95 || got > want*1.35+15 {
		t.Errorf("%s took %.0f ms, want about %.0f", what, got, want)
	}
}

func TestPretendEngineKeepsItsSpeed(t *testing.T) {
	target := pretend(t, Speed{Slots: 2, Context: 4096, PromptRate: 1000, OutputRate: 50, SharedOutputRate: 25, Batch: 2048})
	cold := ask(t.Context(), http.DefaultClient, target, "", said(200))
	if cold.End != Completed || cold.PromptTokens != 201 || cold.CachedTokens != 0 || cold.GeneratedTokens != 10 {
		t.Fatalf("got %+v", cold)
	}
	near(t, "a cold prompt", cold.FirstTextMS, 201)
	near(t, "ten tokens", cold.TotalMS, 201+9*20)
	warm := ask(t.Context(), http.DefaultClient, target, "", said(200, "and more"))
	if warm.PromptTokens != 204 || warm.CachedTokens != 201 {
		t.Fatalf("got %+v", warm)
	}
	near(t, "a warm prompt", warm.FirstTextMS, 3)
	again := ask(t.Context(), http.DefaultClient, target, "", said(200, "and more"))
	if again.CachedTokens != 203 {
		t.Fatalf("a repeated prompt left %d tokens cached, at least one must be read again", again.CachedTokens)
	}

	answers := make(chan Record, 3)
	for number := range 3 {
		turn := said(1, fmt.Sprint("question ", number))
		turn.MaxTokens = 20
		go func() { answers <- ask(t.Context(), http.DefaultClient, target, fmt.Sprint(number), turn) }()
	}
	first, second, third := <-answers, <-answers, <-answers
	near(t, "the first of two at once", first.TotalMS, 19*40)
	near(t, "the second of two at once", second.TotalMS, 19*40)
	near(t, "the one that waited for a slot", third.TotalMS, 19*40+19*20)
}

func TestPretendEngineForgetsTheOldestConversation(t *testing.T) {
	target := pretend(t, Speed{Slots: 2, Context: 4096, PromptRate: 1e6, OutputRate: 1e4, SharedOutputRate: 1e4, Batch: 2048})
	cached := func(name string) int {
		turn := Turn{ID: "x", Session: "x", MaxTokens: 1, Messages: []Message{{"system", strings.Repeat(name+" ", 50)}, {"user", "go"}}}
		return ask(t.Context(), http.DefaultClient, target, "", turn).CachedTokens
	}
	for step, want := range []struct {
		name string
		hit  bool
	}{{"a", false}, {"b", false}, {"a", true}, {"c", false}, {"a", true}, {"b", false}} {
		if got := cached(want.name); got > 10 != want.hit {
			t.Fatalf("step %d: %s reused %d tokens", step, want.name, got)
		}
	}
}

func TestPretendEngineStopsForAClientThatLeaves(t *testing.T) {
	target := pretend(t, Speed{Slots: 1, Context: 4096, PromptRate: 1e6, OutputRate: 100, SharedOutputRate: 100, Batch: 2048})
	ctx, leave := context.WithCancel(t.Context())
	long := said(5)
	long.MaxTokens = 4000
	ended := make(chan Record, 1)
	go func() { ended <- ask(ctx, http.DefaultClient, target, "", long) }()
	time.Sleep(100 * time.Millisecond)
	leave()
	<-ended
	if next := ask(t.Context(), http.DefaultClient, target, "", said(5)); next.End != Completed || next.TotalMS > 400 {
		t.Fatalf("the slot was not given back: %+v", next)
	}
}

func TestPretendEngineRefusals(t *testing.T) {
	target := pretend(t, Speed{Slots: 1, Context: 100, PromptRate: 1e6, OutputRate: 1e4, SharedOutputRate: 1e4, Batch: 2048})
	if got := ask(t.Context(), http.DefaultClient, target, "", said(100)); got.End != Refused || !strings.Contains(got.Error, "exceeds the available context") {
		t.Fatalf("got %+v", got)
	}
	nearly := said(95)
	nearly.MaxTokens = 50
	if got := ask(t.Context(), http.DefaultClient, target, "", nearly); got.End != Completed || got.GeneratedTokens != 4 {
		t.Fatalf("got %+v", got)
	}
	response, err := http.Post(target.URL+"/v1/chat/completions", "", strings.NewReader(`{"messages":[{"role":"user","content":"x"}],"max_tokens":1,"stream":true,"id_slot":7}`))
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if content, _ := io.ReadAll(response.Body); response.StatusCode != 400 {
		t.Fatalf("got %d %s", response.StatusCode, content)
	}
	if _, err := NewEngine(Speed{Slots: 1, Context: 1, PromptRate: 1, OutputRate: 1, SharedOutputRate: 2, Batch: 1}, "", ""); err == nil {
		t.Fatal("an engine that is faster when shared was accepted")
	}
}
