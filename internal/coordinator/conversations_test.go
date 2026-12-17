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

func inBackground(s shape) shape {
	s.background = true
	return s
}

func TestBackgroundWorkLeavesARestingConversationAlone(t *testing.T) {
	m := fleet(t, 2, "a")
	m.maxHold = time.Minute
	long := strings.Repeat("x", 9000)
	m.complete(start, m.place(start, talk(long)))
	running := m.place(start, inBackground(talk("item 1")))
	if running == nil {
		t.Fatal("background work did not use the empty slot")
	}
	if got := m.place(start.Add(59*time.Second), inBackground(talk("item 2"))); got != nil {
		t.Fatal("background work pushed out a conversation that may return")
	}
	m.complete(start.Add(50*time.Second), running)
	second := m.place(start.Add(59*time.Second), inBackground(talk("item 2")))
	if second == nil || second.work.ForgottenTokens != 0 {
		t.Fatalf("background work did not reuse its own slot: %+v", second)
	}
	if _, known := m.members["a"].remembered[talk(long).prefixes[0].Key]; !known {
		t.Fatal("the conversation was forgotten")
	}
	m.leaseTimeout, m.quietAfter = time.Hour, 0
	if got := m.place(start.Add(61*time.Second), inBackground(talk("item 3"))); got == nil {
		t.Fatal("a conversation that did not return blocks background work for good")
	}
}

func TestHoldFollowsTheUsualPause(t *testing.T) {
	var r returns
	if got := r.patience(time.Minute); got != time.Minute {
		t.Fatalf("got %v before any pause was seen", got)
	}
	r.gap.Add(2, 20)
	if got := r.patience(time.Minute); got != time.Minute {
		t.Fatalf("got %v after a single pause", got)
	}
	r.seen = enoughGaps
	if got := r.patience(time.Minute); got != 10*time.Second {
		t.Fatalf("got %v for pauses of 2 s", got)
	}
	r.gap.Add(200, 20)
	if got := r.patience(time.Minute); got != time.Minute {
		t.Fatalf("got %v, above the limit", got)
	}
}

func TestInteractiveWorkTakesABackgroundSlotFirst(t *testing.T) {
	m := fleet(t, 2, "a")
	m.maxHold = 0
	m.complete(start, m.place(start, talk("a conversation")))
	m.complete(start.Add(time.Second), m.place(start, inBackground(talk("item"))))
	m.place(start.Add(2*time.Second), talk("a new conversation"))
	if held := m.members["a"].held; len(held) != 2 || held[0].background || held[1].background {
		t.Fatalf("the older conversation was pushed out before the finished item: %+v", held)
	}
	if len(m.returns.paused) != 1 {
		t.Fatalf("%d conversations are expected back, want only the interactive one", len(m.returns.paused))
	}
}

func TestBackgroundWorkWaitsBehindEverythingElse(t *testing.T) {
	s := serve(t)
	defer s.stop()
	c := s.coordinator
	for i, background := range []bool{true, false, true, false} {
		wanted := talk(fmt.Sprint(i))
		wanted.background, wanted.turn = background, start.Add(time.Duration(i)*time.Second)
		go c.reserve(t.Context(), wanted, nil)
		for waiting := 0; waiting != i+1; {
			c.mu.Lock()
			waiting = len(c.waiting)
			c.mu.Unlock()
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	var got []time.Duration
	for _, w := range c.waiting {
		got = append(got, w.shape.turn.Sub(start)/time.Second)
	}
	if !slices.Equal(got, []time.Duration{1, 3, 0, 2}) {
		t.Fatalf("the queue is %v", got)
	}
}

func TestConversationWaitsForABackgroundItemInsteadOfPushingAnotherOut(t *testing.T) {
	m := fleet(t, 2, "a")
	m.maxHold = time.Minute
	m.complete(start, m.place(start, talk(strings.Repeat("x", 9000))))
	item := m.place(start, inBackground(talk("item")))
	w := &waiter{shape: talk("a new conversation")}
	place := func(now time.Time) *attempt {
		return m.offer(now, scheduler.FastestFinish, m.candidates(now), w)
	}
	if got := place(start.Add(time.Millisecond)); got != nil {
		t.Fatal("a new conversation pushed out another one although a background item ends soon")
	}
	m.complete(start.Add(200*time.Millisecond), item)
	got := place(start.Add(200 * time.Millisecond))
	if got == nil || got.work.ForgottenTokens != 0 {
		t.Fatalf("it did not take the slot of the finished item: %+v", got)
	}

	m = fleet(t, 2, "a")
	m.complete(start, m.place(start, talk(strings.Repeat("x", 9000))))
	m.place(start, inBackground(talk("item")))
	w = &waiter{shape: talk("a new conversation")}
	place(start.Add(time.Millisecond))
	if got := place(start.Add(time.Minute)); got == nil {
		t.Fatal("it waits for good for an item that does not end")
	}
}

func withRestSlots(m *membership, rest uint32) *membership {
	for _, current := range m.members {
		current.status.RestSlots = rest
	}
	return m
}

func TestRestSlotsKeepBackgroundWorkToTheOthers(t *testing.T) {
	m := withRestSlots(fleet(t, 3, "a"), 1)
	m.maxHold = time.Minute
	first := m.place(start, inBackground(talk("item 1")))
	second := m.place(start, inBackground(talk("item 2")))
	if first == nil || second == nil {
		t.Fatal("background work did not use the two work slots")
	}
	if got := m.place(start, inBackground(talk("item 3"))); got != nil {
		t.Fatal("background work took the slot kept for conversations")
	}
	conversation := m.place(start, talk(strings.Repeat("x", 9000)))
	if conversation == nil {
		t.Fatal("a conversation waited although its slot was free")
	}
	m.complete(start.Add(time.Second), conversation)
	m.complete(start.Add(time.Second), first)
	next := m.place(start.Add(2*time.Second), inBackground(talk("item 3")))
	if next == nil {
		t.Fatal("background work waited for a resting conversation although a work slot was free")
	}
	if _, known := m.members["a"].remembered[talk(strings.Repeat("x", 9000)).prefixes[0].Key]; !known {
		t.Fatal("the resting conversation was pushed out")
	}
}

func TestConversationsBeyondRestSlotsCountAgainstBackgroundWork(t *testing.T) {
	m := withRestSlots(fleet(t, 4, "a"), 1)
	for i := range 2 {
		if m.place(start, talk(fmt.Sprint("conversation ", i))) == nil {
			t.Fatalf("conversation %d did not start", i)
		}
	}
	if m.members["a"].workInUse() != 1 {
		t.Fatalf("two conversations with one rest slot use %d work slots, want 1", m.members["a"].workInUse())
	}
	if m.place(start, inBackground(talk("item 1"))) == nil || m.place(start, inBackground(talk("item 2"))) == nil {
		t.Fatal("background work did not get the two free work slots")
	}
	if got := m.place(start, inBackground(talk("item 3"))); got != nil {
		t.Fatal("background work ran past the work slots")
	}
}

func TestWithoutRestSlotsBackgroundWorkUsesEverySlot(t *testing.T) {
	m := fleet(t, 2, "a")
	if m.place(start, inBackground(talk("item 1"))) == nil || m.place(start, inBackground(talk("item 2"))) == nil {
		t.Fatal("an older worker without rest slots lost a slot to background work")
	}
}

func TestLoadCountsOnlyWorkSlots(t *testing.T) {
	s := serve(t)
	defer s.stop()
	c := s.coordinator
	members := withRestSlots(fleet(t, 4, "a"), 2)
	members.place(start, talk("a conversation"))
	members.place(start, inBackground(talk("item")))
	c.mu.Lock()
	c.members = members
	c.mu.Unlock()
	if slots, wanted := c.Load(); slots != 2 || wanted != 1 {
		t.Fatalf("got %d slots and %d wanted, want 2 and 1", slots, wanted)
	}
	c.mu.Lock()
	members.place(start, talk("another conversation"))
	members.place(start, talk("a third conversation"))
	c.mu.Unlock()
	if slots, wanted := c.Load(); slots != 2 || wanted != 2 {
		t.Fatalf("got %d slots and %d wanted with a conversation past the rest slots, want 2 and 2", slots, wanted)
	}
}

func TestRestSlotsMustLeaveAWorkSlot(t *testing.T) {
	for _, test := range []struct {
		total, rest uint32
		valid       bool
	}{{4, 0, true}, {4, 3, true}, {4, 4, false}, {0, 1, false}, {0, 0, true}} {
		status := ready(test.total)
		status.RestSlots = test.rest
		if err := validateStatus(status); (err == nil) != test.valid {
			t.Errorf("%d slots with %d rest slots: got %v", test.total, test.rest, err)
		}
	}
}
