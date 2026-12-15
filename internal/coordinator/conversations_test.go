package coordinator

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
	"github.com/darved2305/Tessera/internal/prefix"
	"github.com/darved2305/Tessera/internal/scheduler"
)

func talk(contents ...string) shape {
	r := Request{MaxTokens: 10}
	for i, content := range contents {
		r.Messages = append(r.Messages, &tesserav1.ChatMessage{Role: []string{"user", "assistant"}[i%2], Content: content})
	}
	return shapeOf("d", r)
}

func fleet(t *testing.T, slots uint32, ids ...workerID) *membership {
	t.Helper()
	m := newMembership(time.Hour, time.Hour, 10, 20)
	for _, id := range ids {
		r := request(id, "run", 1)
		r.status = serving(slots, "d")
		r.status.Models[0].TokensPerByte = 1
		r.status.Speeds = []*tesserav1.Speed{{Concurrency: 1, PromptTokensPerSecond: 1000, GenerationTokensPerSecond: 50}}
		mustRegister(t, m, start, r, sessionID(id))
	}
	return m
}

func (m *membership) place(now time.Time, s shape) *attempt {
	return m.offer(now, scheduler.FastestFinish, m.candidates(now), &waiter{shape: s})
}

func (m *membership) complete(now time.Time, a *attempt) {
	finished := &tesserav1.Finished{Outcome: tesserav1.Outcome_OUTCOME_COMPLETED, PromptTokens: uint32(a.shape.bytes()), GeneratedTokens: 10}
	owner := m.members[a.worker]
	for _, boundary := range a.shape.prefixes {
		if owner.remembered == nil {
			owner.remembered = map[prefix.Key]struct{}{}
		}
		owner.remembered[boundary.Key] = struct{}{}
	}
	m.keep(a, finished, now)
	m.releaseAttempt(a)
}

func TestNewConversationAvoidsPushingOutOneThatWillReturn(t *testing.T) {
	m := fleet(t, 1, "a", "b")
	long, short := strings.Repeat("x", 9000), "hello"
	first := m.place(start, talk(long))
	m.complete(start, first)
	second := m.place(start, talk(short))
	if second.worker == first.worker {
		t.Fatal("a new request took the worker with a conversation although another was empty")
	}
	m.complete(start, second)
	third := m.place(start.Add(time.Second), talk("something new"))
	if third.worker != second.worker {
		t.Fatal("a new request pushed out the long conversation instead of the short one")
	}
	if third.work.ForgottenTokens != unknownShare*float64(len(short)) {
		t.Fatalf("pushing out %d tokens was counted as %v", len(short), third.work.ForgottenTokens)
	}
	m.complete(start.Add(time.Second), third)
	back := m.place(start.Add(2*time.Second), talk(long, "answer", "next"))
	if back.worker != first.worker || back.work.ForgottenTokens != 0 || back.work.PromptTokens > 20 {
		t.Fatalf("the long conversation went to %s and reads %d tokens", back.worker, back.work.PromptTokens)
	}
}

func TestHeldConversationsFollowTheWorker(t *testing.T) {
	m := fleet(t, 2, "a")
	owner := m.members["a"]
	system := strings.Repeat("rules ", 50)
	one, two := m.place(start, talk(system, "ok", "one")), m.place(start, talk(system, "ok", "two"))
	if len(owner.held) != 2 || m.place(start, talk("three")) != nil {
		t.Fatalf("%d conversations are held", len(owner.held))
	}
	m.complete(start.Add(time.Second), one)
	m.complete(start.Add(2*time.Second), two)
	three := m.place(start.Add(3*time.Second), talk("three"))
	if len(owner.held) != 2 || owner.held[0].attempt != "" || owner.held[0].last().Key != two.shape.prefixes[2].Key {
		t.Fatalf("the newest conversation was pushed out: %+v", owner.held)
	}
	if _, known := owner.remembered[one.shape.prefixes[2].Key]; known {
		t.Error("the coordinator still expects to reuse a conversation it pushed out")
	}
	if _, known := owner.remembered[system1(two)]; !known {
		t.Error("the system prompt another conversation still holds was forgotten")
	}
	m.closeAttempt(three, errOfferExpired)
	if len(owner.held) != 1 {
		t.Fatalf("a failed request still holds a place: %+v", owner.held)
	}
	if err := m.heartbeat(start.Add(3*time.Second), "a", "a", 2, beat(owner.status)); err != nil {
		t.Fatal(err)
	}
	if len(owner.held) != 0 {
		t.Fatal("a conversation the worker no longer reports is still held")
	}
}

func system1(a *attempt) prefix.Key { return a.shape.prefixes[0].Key }

func TestSavedConversationsAreStillExpected(t *testing.T) {
	m := fleet(t, 1, "a")
	m.members["a"].status.SavesConversations = true
	first := m.place(start, talk("first"))
	m.complete(start, first)
	m.complete(start, m.place(start, talk("second")))
	if m.members["a"].reusableBytes(talk("first", "ok", "more")) != len("first") {
		t.Fatal("a conversation kept on disk was written off")
	}
}

func TestChanceOfReturningIsLearned(t *testing.T) {
	var r returns
	if r.chance(time.Hour) != unknownShare {
		t.Fatalf("with nothing observed the chance is %v", r.chance(time.Hour))
	}
	now := start
	for i := range 40 {
		s := talk(fmt.Sprint("chat ", i))
		r.arrive(&s, now, time.Minute, 20)
		r.pause(s, now, 20)
		now = now.Add(10 * time.Second)
		if i%2 == 0 {
			next := talk(fmt.Sprint("chat ", i), "answer", "more")
			r.arrive(&next, now, time.Minute, 20)
			if !next.began.Equal(s.began) {
				t.Fatal("a follow-up did not keep the start of its conversation")
			}
		}
	}
	soon, later, never := r.chance(0), r.chance(10*time.Second), r.chance(2*time.Minute)
	if soon < 0.35 || soon > 0.7 || later >= soon || never > 0.01 {
		t.Fatalf("half of the conversations return after 10 s, the chances are %v, %v and %v", soon, later, never)
	}
	if gap, _ := r.gap.Value(); math.Abs(gap-10) > 0.01 {
		t.Fatalf("the learned pause is %v s", gap)
	}
	if len(r.paused) > 6 {
		t.Fatalf("%d conversations that never returned are still tracked", len(r.paused))
	}
}

func TestTrackedConversationsAreBounded(t *testing.T) {
	var r returns
	for i := range 3 * mostConversations {
		s := talk(fmt.Sprint(i))
		s.began = start
		r.pause(s, start.Add(time.Duration(i)*time.Millisecond), 20)
		if len(r.paused) > mostConversations {
			t.Fatalf("%d conversations are tracked", len(r.paused))
		}
	}
	latest := talk(fmt.Sprint(3*mostConversations-1), "ok", "more")
	if r.arrive(&latest, start.Add(time.Hour), time.Hour, 20); !latest.began.Equal(start) {
		t.Fatal("the latest conversation was forgotten")
	}
}

func TestRunningConversationsGoFirstWithinALimit(t *testing.T) {
	var r returns
	first := talk("a")
	r.arrive(&first, start, 20*time.Second, 20)
	r.pause(first, start.Add(5*time.Second), 20)
	young := talk("a", "ok", "more")
	r.arrive(&young, start.Add(8*time.Second), 20*time.Second, 20)
	if !young.turn.Equal(start) {
		t.Fatalf("a conversation that began 8 s ago is placed at %v", young.turn.Sub(start))
	}
	r.pause(young, start.Add(90*time.Second), 20)
	old := talk("a", "ok", "more", "ok", "again")
	r.arrive(&old, start.Add(100*time.Second), 20*time.Second, 20)
	if !old.began.Equal(start) || !old.turn.Equal(start.Add(80*time.Second)) {
		t.Fatalf("an old conversation is placed at %v", old.turn.Sub(start))
	}
	again := old
	r.pause(old, start.Add(101*time.Second), 20)
	r.arrive(&again, start.Add(102*time.Second), time.Hour, 20)
	if !again.began.Equal(start) {
		t.Fatal("a request sent again lost its conversation's place")
	}
}

func TestQueueServesTheOldestTurnFirst(t *testing.T) {
	s := serve(t)
	defer s.stop()
	c := s.coordinator
	order := []time.Duration{30, 10, 20, 10, 40}
	for i, turn := range order {
		wanted := talk(fmt.Sprint(i))
		wanted.turn = start.Add(turn * time.Second)
		go c.reserve(t.Context(), wanted, nil)
		for waiting := 0; waiting != i+1; {
			c.mu.Lock()
			waiting = len(c.waiting)
			c.mu.Unlock()
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	var got []int
	for _, w := range c.waiting {
		for i := range order {
			if w.shape.prefixes[0].Key == talk(fmt.Sprint(i)).prefixes[0].Key {
				got = append(got, i)
			}
		}
	}
	if !slices.Equal(got, []int{1, 3, 2, 0, 4}) {
		t.Fatalf("the queue is %v", got)
	}
}

func TestCountingTokensHoldsNoConversation(t *testing.T) {
	body := map[string]any{"messages": []any{map[string]any{"role": "user", "content": "x"}}}
	if s := shapeOf("d", Request{API: tesserav1.API_API_COUNT_TOKENS, Body: body}); len(s.prefixes) != 0 {
		t.Fatal("counting tokens was treated as part of a conversation")
	}
	if s := shapeOf("d", Request{API: tesserav1.API_API_MESSAGES, Body: body}); len(s.prefixes) != 1 {
		t.Fatal("a message was not")
	}
}

func TestPushedOutConversationIsTheOldestIdleOne(t *testing.T) {
	m := fleet(t, 2, "a")
	owner := m.members["a"]
	owner.held = []heldConversation{{prefixes: talk("busy").prefixes, attempt: "running"}, {prefixes: talk("idle").prefixes, usedAt: start}}
	if taken, forgotten := owner.slotFor(talk("new")); taken != 1 || forgotten != len("idle") {
		t.Fatalf("got %d, %d", taken, forgotten)
	}
	if taken, forgotten := owner.slotFor(talk("busy", "ok", "more")); taken != 1 || forgotten != len("idle") {
		t.Fatalf("a conversation that is being answered gave up its place: %d, %d", taken, forgotten)
	}
	owner.status.TotalSlots = 3
	if taken, forgotten := owner.slotFor(talk("new")); taken != -1 || forgotten != 0 {
		t.Fatalf("a conversation was pushed out although there is room: %d, %d", taken, forgotten)
	}
}

func TestAbandonedRequestKeepsItsPlaceInTheQueue(t *testing.T) {
	s := serve(t)
	defer s.stop()
	c := s.coordinator
	r := request("mac", "run", 1)
	r.status = serving(1, "d")
	c.mu.Lock()
	mustRegister(t, c.members, time.Now(), r, "session")
	c.mu.Unlock()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	asked := time.Now()
	if _, err := c.Generate(ctx, Request{Model: "d", MaxTokens: 5, Messages: []*tesserav1.ChatMessage{{Role: "user", Content: "hi"}}}, nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	again := talk("hi")
	if c.members.returns.arrive(&again, time.Now(), time.Minute, 20); again.began.Sub(asked) > 15*time.Millisecond {
		t.Fatal("a request that was not answered went to the back of the queue")
	}
}
