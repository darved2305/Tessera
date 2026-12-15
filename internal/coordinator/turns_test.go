package coordinator

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
	"github.com/darved2305/Tessera/internal/prefix"
)

type asked map[string]any

func said(role, text string) any { return map[string]any{"role": role, "content": text} }

func text(name string, words int) string { return name + strings.Repeat(" word", words) }

func (a asked) with(field string, value any) asked {
	changed := asked{}
	for name, known := range a {
		changed[name] = known
	}
	changed[field] = value
	return changed
}

func (a asked) then(messages ...any) asked {
	return a.with("messages", append(slices.Clone(a["messages"].([]any)), messages...))
}

func (a asked) shape() shape {
	return shapeOf("d", Request{API: tesserav1.API_API_CHAT, Body: a, MaxTokens: 100})
}

func answered(a asked, at time.Time, worker workerID, finished *tesserav1.Finished) *turn {
	s := a.shape()
	return &turn{at: at, digest: s.digest, api: s.api, key: s.prefixes[len(s.prefixes)-1].Key, parts: s.parts,
		worker: worker, session: sessionID(worker), finished: finished}
}

func TestEveryCauseOfARereadIsNamed(t *testing.T) {
	tools := func(names ...string) []any {
		var list []any
		for _, name := range names {
			list = append(list, map[string]any{"name": text(name, 200)})
		}
		return list
	}
	first := asked{"tools": tools("a", "b", "c"), "system": text("rules", 400), "messages": []any{said("user", text("one", 100)), said("assistant", "ok"), said("user", text("two", 100))}}
	next := first.then(said("assistant", "fine"), said("user", "three"))
	tokens := func(a asked) uint32 { return uint32(bytesOf(a.shape().parts) / 5) }
	matching := func(count uint32) *uint32 { return &count }
	const slot, gone = tesserav1.Place_PLACE_SLOT, tesserav1.Place_PLACE_GONE
	long := text("long answer", 800)
	for name, test := range map[string]struct {
		next     asked
		worker   workerID
		left     bool
		finished *tesserav1.Finished
		cause    tesserav1.Cause
		fields   string
	}{
		"everything reused": {next: next, finished: &tesserav1.Finished{EarlierTurn: slot, CachedPromptTokens: tokens(first)}},
		"a little reread":   {next: next, finished: &tesserav1.Finished{EarlierTurn: slot, CachedPromptTokens: tokens(first) - 200}},
		"no counters":       {next: next, finished: &tesserav1.Finished{EarlierTurn: gone}},
		"one tool":          {next: next.with("tools", tools("a", "x", "c")), finished: &tesserav1.Finished{EarlierTurn: slot}, cause: tesserav1.Cause_CAUSE_TOOLS, fields: "tools[1]"},
		"tool order":        {next: next.with("tools", tools("a", "c", "b")), finished: &tesserav1.Finished{EarlierTurn: slot}, cause: tesserav1.Cause_CAUSE_TOOLS, fields: "tools[1]"},
		"a tool added":      {next: next.with("tools", tools("a", "b", "c", "d")), finished: &tesserav1.Finished{EarlierTurn: slot}, cause: tesserav1.Cause_CAUSE_TOOLS, fields: "tools[3]"},
		"system prompt":     {next: next.with("system", text("other rules", 400)), finished: &tesserav1.Finished{EarlierTurn: slot}, cause: tesserav1.Cause_CAUSE_SYSTEM, fields: "system[0]"},
		"a long system prompt and little else": {next: asked{"messages": []any{said("system", text("now 12:01 rules", 800)), said("user", "one")}}, finished: &tesserav1.Finished{EarlierTurn: slot},
			cause: tesserav1.Cause_CAUSE_SYSTEM, fields: "messages[0]"},
		"system and tools": {next: next.with("system", text("other", 400)).with("tools", tools("z", "b", "c")), finished: &tesserav1.Finished{EarlierTurn: slot},
			cause: tesserav1.Cause_CAUSE_TOOLS, fields: "tools[0],system[0]"},
		"an old message": {next: next.with("messages", append([]any{said("user", text("changed", 100))}, next["messages"].([]any)[1:]...)), finished: &tesserav1.Finished{EarlierTurn: slot},
			cause: tesserav1.Cause_CAUSE_MESSAGES, fields: "messages[0]"},
		"history cut back": {next: first.with("messages", first["messages"].([]any)[:1]), finished: &tesserav1.Finished{EarlierTurn: slot}, cause: tesserav1.Cause_CAUSE_MESSAGES, fields: "messages[1]"},
		"a late edit of a lost conversation": {next: next.with("messages", append(slices.Clone(next["messages"].([]any)[:2]), said("user", "two!"), said("assistant", "fine"), said("user", "three"))),
			finished: &tesserav1.Finished{EarlierTurn: gone, MemoryAgeMs: 1 << 40}, cause: tesserav1.Cause_CAUSE_PUSHED_OUT},
		"pushed out":          {next: next, finished: &tesserav1.Finished{EarlierTurn: gone, MemoryAgeMs: 60_001}, cause: tesserav1.Cause_CAUSE_PUSHED_OUT},
		"restarted":           {next: next, finished: &tesserav1.Finished{EarlierTurn: gone, MemoryAgeMs: 59_999}, cause: tesserav1.Cause_CAUSE_RESTARTED},
		"busy":                {next: next, finished: &tesserav1.Finished{EarlierTurn: tesserav1.Place_PLACE_BUSY}, cause: tesserav1.Cause_CAUSE_BUSY},
		"branched":            {next: next, finished: &tesserav1.Finished{EarlierTurn: tesserav1.Place_PLACE_BRANCHED}, cause: tesserav1.Cause_CAUSE_BRANCHED},
		"another worker":      {next: next, worker: "b", finished: &tesserav1.Finished{EarlierTurn: gone}, cause: tesserav1.Cause_CAUSE_MOVED},
		"its worker left":     {next: next, worker: "b", left: true, finished: &tesserav1.Finished{EarlierTurn: gone}, cause: tesserav1.Cause_CAUSE_WORKER_LEFT},
		"template":            {next: next, finished: &tesserav1.Finished{EarlierTurn: slot, CachedPromptTokens: 50, MatchingPromptTokens: matching(50)}, cause: tesserav1.Cause_CAUSE_TEMPLATE},
		"engine":              {next: next, finished: &tesserav1.Finished{EarlierTurn: slot, CachedPromptTokens: 50, MatchingPromptTokens: matching(tokens(first))}, cause: tesserav1.Cause_CAUSE_ENGINE},
		"setting":             {next: next.with("tool_choice", "none"), finished: &tesserav1.Finished{EarlierTurn: slot, MatchingPromptTokens: matching(0)}, cause: tesserav1.Cause_CAUSE_SETTINGS, fields: "tool_choice"},
		"setting, same text":  {next: next.with("tool_choice", "none"), finished: &tesserav1.Finished{EarlierTurn: slot, MatchingPromptTokens: matching(tokens(first))}, cause: tesserav1.Cause_CAUSE_ENGINE},
		"nothing to go on":    {next: next, finished: &tesserav1.Finished{EarlierTurn: slot}, cause: tesserav1.Cause_CAUSE_UNKNOWN},
		"an older worker":     {next: next, finished: &tesserav1.Finished{}, cause: tesserav1.Cause_CAUSE_UNKNOWN},
		"the previous answer": {next: first.then(said("assistant", long), said("user", "three")), finished: &tesserav1.Finished{EarlierTurn: slot, CachedPromptTokens: tokens(first)}, cause: tesserav1.Cause_CAUSE_ANSWER},
	} {
		t.Run(name, func(t *testing.T) {
			before := first
			if strings.HasPrefix(name, "a long system") {
				before = asked{"messages": []any{said("system", text("now 12:00 rules", 800)), said("user", "one")}}
			}
			earlier := answered(before, start, "a", &tesserav1.Finished{PromptTokens: tokens(before), GeneratedTokens: 900})
			if name != "no counters" {
				test.finished.PromptTokens, test.finished.PromptMs = tokens(test.next), 1000
			}
			worker := test.worker
			if worker == "" {
				worker = "a"
			}
			got := explainReread(answered(test.next, start.Add(time.Minute), worker, test.finished), earlier, test.left, 256)
			if got.cause != test.cause || strings.Join(got.fields, ",") != test.fields {
				t.Fatalf("got %v %v, %d tokens", got.cause, got.fields, got.tokens)
			}
			if (got.cause == 0) != (got.tokens == 0) || got.tokens > int(test.finished.PromptTokens) || got.ms < 0 || got.ms > 1000 {
				t.Fatalf("%d of %d tokens were read again in %v ms", got.tokens, test.finished.PromptTokens, got.ms)
			}
		})
	}
	shortened := answered(first, start, "a", &tesserav1.Finished{PromptTokens: tokens(first), GeneratedTokens: 20})
	replaced := first.then(said("assistant", long), said("user", "three"))
	if got := explainReread(answered(replaced, start, "a", &tesserav1.Finished{PromptTokens: tokens(replaced), CachedPromptTokens: tokens(first), EarlierTurn: slot}), shortened, false, 256); got.tokens != 0 {
		t.Fatalf("an answer of 20 tokens is said to cost %d", got.tokens)
	}
	if got := explainReread(answered(next, start, "a", &tesserav1.Finished{PromptTokens: 5000, EarlierTurn: gone}), nil, false, 1); got.tokens != 0 {
		t.Fatal("a conversation that was never seen is said to be read again")
	}
}

func TestEarlierTurnIsFound(t *testing.T) {
	known := newTurns(3)
	add := func(a asked, earlier *turn) *turn {
		added := answered(a, start, "a", &tesserav1.Finished{PromptTokens: 1})
		known.add(added, earlier)
		return added
	}
	one := asked{"system": text("rules", 100), "messages": []any{said("user", text("one", 20))}}
	other := one.with("messages", []any{said("user", text("other", 20))})
	first := add(one, nil)
	add(other, nil)
	if known.find(one.with("messages", []any{said("user", text("new", 20))}).shape()) != nil {
		t.Error("a new conversation with the same rules was linked to an old one")
	}
	follow := one.then(said("assistant", "ok"), said("user", "more"))
	if known.find(follow.shape()) != first {
		t.Error("a follow-up was not linked")
	}
	if known.find(follow.with("system", "changed").shape()) != first {
		t.Error("a follow-up with another system prompt was not linked")
	}
	elsewhere := follow.shape()
	elsewhere.digest = "another model"
	if known.find(elsewhere) != nil {
		t.Error("turns of different models were linked")
	}
	second := add(follow, first)
	if second.conversation != first.conversation || second.number != 2 {
		t.Errorf("the second turn is %d.%d", second.conversation, second.number)
	}
	add(one.with("messages", []any{said("user", "x")}), nil)
	if len(known.kept) != 3 || len(known.byKey) != 3 {
		t.Errorf("%d turns and %d keys are kept", len(known.kept), len(known.byKey))
	}
	if known.find(follow.then(said("assistant", "ok"), said("user", "again")).shape()) != second {
		t.Error("the newest turn was not preferred")
	}
	off := newTurns(0)
	if off.add(first, nil); off.find(follow.shape()) != nil || len(off.list(start)) != 0 {
		t.Error("turns are kept although that is turned off")
	}
}

func TestTurnsHoldNoText(t *testing.T) {
	c, err := New(Config{HeartbeatInterval: time.Second, LeaseTimeout: time.Minute, Retention: time.Minute, RegistrationTimeout: time.Second, ShutdownTimeout: time.Second,
		MaxWorkers: 1, MaxQueue: 1, MaxAttempts: 1, QueueTimeout: time.Second, OfferTimeout: time.Second, Policy: "fastest_finish", LearningWindow: 1, KeptTurns: 5, RereadTokens: 1}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	body := asked{"tools": []any{map[string]any{"name": "SECRET"}}, "system": "SECRET", "tool_choice": "SECRET", "messages": []any{said("SECRET", "SECRET")}}
	for _, changed := range []string{"", "tools", "tool_choice"} {
		s := body.shape()
		if changed != "" {
			s = body.with(changed, "SECRET too").shape()
		}
		s.earlier = c.turns.find(s)
		details := c.explain(&attempt{shape: s, worker: "a"}, Answer{Finished: &tesserav1.Finished{PromptTokens: 100, EarlierTurn: tesserav1.Place_PLACE_SLOT}})
		if strings.Contains(fmt.Sprint(details...), "SECRET") {
			t.Fatalf("the log shows %v", details)
		}
	}
	listed, err := c.ListTurns(context.Background(), nil)
	if err != nil || !listed.Enabled || len(listed.Turns) != 3 || listed.Turns[1].Cause != tesserav1.Cause_CAUSE_TOOLS || strings.Contains(listed.String(), "SECRET") {
		t.Fatalf("got %v, %v", listed, err)
	}
	if kept := fmt.Sprintf("%+v", *c.turns.kept[0]); strings.Contains(kept, "SECRET") {
		t.Fatalf("the coordinator keeps %s", kept)
	}
}

func TestCoordinatorExpectsTheSameReplacementAsTheWorker(t *testing.T) {
	m := fleet(t, 2, "a")
	owner := m.members["a"]
	rules := text("rules", 100)
	held := func(a asked, at time.Time) heldConversation {
		return heldConversation{prefixes: a.shape().prefixes, usedAt: at}
	}
	old := asked{"system": rules, "messages": []any{said("user", "old")}}
	live := asked{"system": rules, "messages": []any{said("user", "live")}}
	owner.held = []heldConversation{held(old, start), held(live, start.Add(time.Minute))}
	fresh := asked{"system": rules, "messages": []any{said("user", "new")}}
	if taken, lost := owner.slotFor(fresh.shape()); taken != 0 || lost <= 0 || lost > 60 {
		t.Errorf("a new session takes place %d and costs %d bytes", taken, lost)
	}
	edited := live.then(said("assistant", "ok"), said("user", "one"))
	owner.held[1] = held(edited, start.Add(time.Minute))
	if taken, _ := owner.slotFor(live.then(said("assistant", "ok"), said("user", "two")).shape()); taken != 1 {
		t.Errorf("a rewritten message takes place %d", taken)
	}
	owner.held = owner.held[1:]
	if taken, lost := owner.slotFor(old.then(said("assistant", "ok"), said("user", "back")).shape()); taken != -1 || lost != 0 {
		t.Errorf("a returning session takes place %d although one is free", taken)
	}
	owner.remembered = map[prefix.Key]struct{}{}
	for _, boundary := range edited.shape().prefixes {
		owner.remembered[boundary.Key] = struct{}{}
	}
	owner.hold(&attempt{id: "next", shape: fresh.shape()})
	if _, known := owner.remembered[fresh.shape().prefixes[0].Key]; !known {
		t.Error("the shared rules were forgotten")
	}
	if _, known := owner.remembered[edited.shape().prefixes[3].Key]; known {
		t.Error("the replaced branch is still expected")
	}
}
