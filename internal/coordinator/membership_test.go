package coordinator

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
	"github.com/darved2305/Tessera/internal/prefix"
	"github.com/darved2305/Tessera/internal/scheduler"
)

const (
	testLease     = 6 * time.Second
	testRetention = time.Minute
)

var start = time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)

func beat(status *tesserav1.WorkerStatus, active ...string) *tesserav1.Heartbeat {
	return &tesserav1.Heartbeat{Status: status, ActiveAttempts: active}
}

type fenceRecorder struct {
	causes []error
}

func (f *fenceRecorder) fence(cause error) { f.causes = append(f.causes, cause) }

func ready(slots uint32) *tesserav1.WorkerStatus {
	return &tesserav1.WorkerStatus{Health: tesserav1.RuntimeHealth_RUNTIME_HEALTH_READY, TotalSlots: slots}
}

func request(worker workerID, instance instanceID, attempt uint64) registration {
	return registration{worker: worker, instance: instance, attempt: attempt, status: ready(1)}
}

func mustRegister(t *testing.T, m *membership, now time.Time, r registration, session sessionID) *fenceRecorder {
	t.Helper()
	recorder := &fenceRecorder{}
	if err := m.register(now, r, session, 1, make(chan attemptID, 1), recorder.fence); err != nil {
		t.Fatal(err)
	}
	return recorder
}

func expectError(t *testing.T, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("got error %v, want %v", got, want)
	}
}

func TestNewerConnectionReplacesSession(t *testing.T) {
	m := newMembership(testLease, testRetention, 10, 20)
	old := mustRegister(t, m, start, request("mac", "run-1", 1), "old")
	mustRegister(t, m, start.Add(time.Second), request("mac", "run-1", 2), "new")
	if len(old.causes) != 1 || !errors.Is(old.causes[0], errSessionReplaced) {
		t.Fatalf("old session was fenced with %v", old.causes)
	}

	later := start.Add(2 * time.Second)
	expectError(t, m.heartbeat(later, "mac", "old", 99, beat(ready(40))), errSessionNotActive)
	expectError(t, m.drain(later, "mac", "old", 100), errSessionNotActive)
	expectError(t, m.leave(later, "mac", "old", 101), errSessionNotActive)
	if m.disconnect("mac", "old") {
		t.Fatal("the old session disconnected the new one")
	}
	workers := m.list(later)
	if len(workers) != 1 || workers[0].SessionId != "new" || workers[0].Status.TotalSlots != 1 ||
		workers[0].State != tesserav1.SessionState_SESSION_STATE_CONNECTED || workers[0].LastHeartbeatAgeMs != 1000 {
		t.Fatalf("the old session changed the new one: %v", workers)
	}
}

func TestDelayedRegistrationCannotReplaceNewerConnection(t *testing.T) {
	m := newMembership(testLease, testRetention, 10, 20)
	current := mustRegister(t, m, start, request("mac", "run-1", 2), "new")
	expectError(t, m.register(start, request("mac", "run-1", 1), "late", 1, nil, nil), errStaleConnection)
	expectError(t, m.register(start, request("mac", "run-1", 2), "repeated", 1, nil, nil), errStaleConnection)
	m.disconnect("mac", "new")
	expectError(t, m.register(start, request("mac", "run-1", 1), "late", 1, nil, nil), errStaleConnection)
	if len(current.causes) != 0 {
		t.Fatalf("current session was fenced with %v", current.causes)
	}
}

func TestDuplicateIdentity(t *testing.T) {
	m := newMembership(testLease, testRetention, 10, 20)
	original := mustRegister(t, m, start, request("mac", "run-1", 1), "first")
	expectError(t, m.register(start.Add(testLease), request("mac", "run-2", 1), "second", 1, nil, nil), errDuplicateWorker)
	if len(original.causes) != 0 {
		t.Fatal("a duplicate fenced the running worker")
	}
	mustRegister(t, m, start.Add(testLease+1), request("mac", "run-2", 1), "second")
	if len(original.causes) != 1 || !errors.Is(original.causes[0], errSessionExpired) {
		t.Fatalf("the expired session was fenced with %v", original.causes)
	}
}

func TestRestartAfterDisconnectIsAccepted(t *testing.T) {
	m := newMembership(testLease, testRetention, 10, 20)
	mustRegister(t, m, start, request("mac", "run-1", 7), "first")
	m.disconnect("mac", "first")
	mustRegister(t, m, start, request("mac", "run-2", 1), "second")
}

func TestLateHeartbeatCannotReviveSession(t *testing.T) {
	m := newMembership(testLease, testRetention, 10, 20)
	recorder := mustRegister(t, m, start, request("mac", "run-1", 1), "session")
	if err := m.heartbeat(start.Add(testLease), "mac", "session", 2, beat(ready(1))); err != nil {
		t.Fatalf("heartbeat at the deadline was rejected: %v", err)
	}
	overdue := start.Add(2*testLease + 1)
	expectError(t, m.heartbeat(overdue, "mac", "session", 3, beat(ready(1))), errSessionExpired)
	expectError(t, m.heartbeat(overdue, "mac", "session", 4, beat(ready(1))), errSessionNotActive)
	if len(recorder.causes) != 1 {
		t.Fatalf("session was fenced %d times", len(recorder.causes))
	}
	if worker := m.list(overdue)[0]; worker.Available || worker.State != tesserav1.SessionState_SESSION_STATE_EXPIRED {
		t.Fatalf("expired worker is listed as %v", worker)
	}
}

func TestRepeatedSequenceDoesNotRenewLease(t *testing.T) {
	m := newMembership(testLease, testRetention, 10, 20)
	mustRegister(t, m, start, request("mac", "run-1", 1), "session")
	if err := m.heartbeat(start, "mac", "session", 5, beat(ready(3))); err != nil {
		t.Fatal(err)
	}
	for _, sequence := range []uint64{5, 4, 0} {
		expectError(t, m.heartbeat(start.Add(5*time.Second), "mac", "session", sequence, beat(ready(9))), errStaleSequence)
	}
	if worker := m.list(start.Add(5 * time.Second))[0]; worker.LastHeartbeatAgeMs != 5000 || worker.Status.TotalSlots != 3 {
		t.Fatalf("a repeated message changed the worker: %v", worker)
	}
}

func TestDrainingWorkerStaysUnavailable(t *testing.T) {
	m := newMembership(testLease, testRetention, 10, 20)
	mustRegister(t, m, start, request("mac", "run-1", 1), "session")
	if !m.list(start)[0].Available {
		t.Fatal("ready worker is unavailable")
	}
	if err := m.drain(start, "mac", "session", 2); err != nil {
		t.Fatal(err)
	}
	if err := m.heartbeat(start, "mac", "session", 3, beat(ready(1))); err != nil {
		t.Fatal(err)
	}
	if worker := m.list(start)[0]; worker.Available || worker.State != tesserav1.SessionState_SESSION_STATE_DRAINING {
		t.Fatalf("a heartbeat undid the drain: %v", worker)
	}
	if err := m.leave(start, "mac", "session", 4); err != nil || len(m.list(start)) != 0 {
		t.Fatalf("leave returned %v with %d workers remaining", err, len(m.list(start)))
	}
}

func TestAvailabilityNeedsReadyRuntimeAndFreeSlot(t *testing.T) {
	for name, test := range map[string]struct {
		status *tesserav1.WorkerStatus
		want   bool
	}{
		"ready":    {ready(2), true},
		"no slots": {ready(0), false},
		"starting": {&tesserav1.WorkerStatus{Health: tesserav1.RuntimeHealth_RUNTIME_HEALTH_STARTING, TotalSlots: 2}, false},
		"failed":   {&tesserav1.WorkerStatus{Health: tesserav1.RuntimeHealth_RUNTIME_HEALTH_FAILED, TotalSlots: 2}, false},
	} {
		t.Run(name, func(t *testing.T) {
			m := newMembership(testLease, testRetention, 10, 20)
			r := request("mac", "run-1", 1)
			r.status = test.status
			mustRegister(t, m, start, r, "session")
			if got := m.list(start)[0].Available; got != test.want {
				t.Fatalf("available is %v, want %v", got, test.want)
			}
		})
	}
}

func TestMembershipIsBounded(t *testing.T) {
	m := newMembership(testLease, testRetention, 2, 20)
	mustRegister(t, m, start, request("a", "run", 1), "a1")
	mustRegister(t, m, start.Add(time.Second), request("b", "run", 1), "b1")
	expectError(t, m.register(start.Add(time.Second), request("c", "run", 1), "c1", 1, nil, nil), errClusterFull)
	m.disconnect("a", "a1")
	mustRegister(t, m, start.Add(time.Second), request("c", "run", 1), "c1")
	if workers := m.list(start.Add(time.Second)); len(workers) != 2 || workers[0].WorkerId != "b" || workers[1].WorkerId != "c" {
		t.Fatalf("unexpected members: %v", workers)
	}
	m.expire(start.Add(testRetention + 2*time.Second))
	if len(m.members) != 0 {
		t.Fatalf("%d inactive workers were kept past retention", len(m.members))
	}
}

func TestConcurrentUpdatesKeepOneCurrentSession(t *testing.T) {
	c, err := New(Config{HeartbeatInterval: time.Second, LeaseTimeout: time.Minute, Retention: time.Minute, MaxQueue: 4, MaxAttempts: 2, LearningWindow: 20, Policy: scheduler.FastestFinish, QueueTimeout: time.Minute, OfferTimeout: time.Second, RegistrationTimeout: 5 * time.Second, ShutdownTimeout: 5 * time.Second, MaxWorkers: 10}, discard())
	if err != nil {
		t.Fatal(err)
	}
	const connections = 64
	var accepted, fenced sync.Map
	var group sync.WaitGroup
	for attempt := range uint64(connections) {
		group.Go(func() {
			session := sessionID(fmt.Sprint(attempt + 1))
			_, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			if c.register(request("mac", "run", attempt+1), session, 1, make(chan attemptID, 1), func(cause error) { fenced.Store(session, cause) }) != nil {
				return
			}
			accepted.Store(session, true)
			for sequence := range uint64(50) {
				c.apply("mac", session, &tesserav1.ConnectRequest{
					SessionId: string(session),
					Sequence:  sequence + 2,
					Message:   &tesserav1.ConnectRequest_Heartbeat{Heartbeat: &tesserav1.Heartbeat{Status: ready(uint32(attempt + 1))}},
				})
			}
		})
	}
	group.Wait()
	response, err := c.ListWorkers(t.Context(), nil)
	if err != nil || len(response.Workers) != 1 {
		t.Fatalf("got %v, %v", response, err)
	}
	worker := response.Workers[0]
	if worker.SessionId != fmt.Sprint(connections) || worker.Status.TotalSlots != connections {
		t.Fatalf("session %s reports status written by %d", worker.SessionId, worker.Status.TotalSlots)
	}
	accepted.Range(func(session, _ any) bool {
		if _, wasFenced := fenced.Load(session); wasFenced == (session == sessionID(worker.SessionId)) {
			t.Errorf("session %v has fenced=%v while %s is current", session, wasFenced, worker.SessionId)
		}
		return true
	})
}

func serving(slots uint32, digest string) *tesserav1.WorkerStatus {
	status := ready(slots)
	status.Models = []*tesserav1.Model{{Name: "m", Sha256: digest}}
	return status
}

func offer(m *membership, now time.Time, digest string, failures map[sessionID]time.Time) *attempt {
	return m.offer(now, scheduler.FastestFinish, m.candidates(now), &waiter{shape: shape{digest: digest}, failures: failures})
}

func TestSlotStaysReservedUntilWorkerConfirmsRelease(t *testing.T) {
	m := newMembership(testLease, testRetention, 10, 20)
	r := request("mac", "run", 1)
	r.status = serving(1, "d")
	mustRegister(t, m, start, r, "session")
	if offer(m, start, "another model", nil) != nil {
		t.Fatal("a worker was offered a model it does not serve")
	}
	first := offer(m, start, "d", nil)
	if first == nil || offer(m, start, "d", nil) != nil {
		t.Fatal("one slot must accept exactly one attempt")
	}
	if _, err := m.claim("session", first.id); err != nil {
		t.Fatal(err)
	}
	m.closeAttempt(first, errCallerDone)
	if offer(m, start, "d", nil) != nil {
		t.Fatal("a cancelled attempt gave up its slot before the worker released it")
	}
	if err := m.heartbeat(start, "mac", "session", 2, beat(serving(1, "d"), string(first.id))); err != nil {
		t.Fatal(err)
	}
	if offer(m, start, "d", nil) != nil {
		t.Fatal("the slot was reused while the worker still reports the attempt")
	}
	if err := m.heartbeat(start, "mac", "session", 3, beat(serving(1, "d"))); err != nil {
		t.Fatal(err)
	}
	if offer(m, start, "d", nil) == nil {
		t.Fatal("the released slot is still reserved")
	}
}

func TestClaimsAreFenced(t *testing.T) {
	m := newMembership(testLease, testRetention, 10, 20)
	r := request("mac", "run", 1)
	r.status = serving(4, "d")
	mustRegister(t, m, start, r, "old")
	stale := offer(m, start, "d", nil)
	r.attempt = 2
	mustRegister(t, m, start, r, "new")
	_, err := m.claim("old", stale.id)
	expectError(t, err, errSessionNotActive)
	_, err = m.claim("new", stale.id)
	expectError(t, err, errAttemptClosed)
	if cause := context.Cause(stale.ctx); !errors.Is(cause, errWorkerLost) {
		t.Fatalf("the replaced session left its attempt with %v", cause)
	}

	late := offer(m, start, "d", nil)
	m.closeAttempt(late, errOfferExpired)
	_, err = m.claim("new", late.id)
	expectError(t, err, errAttemptClosed)
	current := offer(m, start, "d", nil)
	if _, err := m.claim("new", current.id); err != nil {
		t.Fatal(err)
	}
	_, err = m.claim("new", current.id)
	expectError(t, err, errAttemptClosed)
	m.releaseAttempt(stale)
	if len(m.members["mac"].attempts) != 1 {
		t.Fatal("a stale attempt released a slot of the new session")
	}
}

func TestFailedWorkerIsUsedAgainOnlyAfterHeartbeat(t *testing.T) {
	m := newMembership(testLease, testRetention, 10, 20)
	r := request("mac", "run", 1)
	r.status = serving(1, "d")
	mustRegister(t, m, start, r, "session")
	failures := map[sessionID]time.Time{"session": start.Add(time.Second)}
	if offer(m, start.Add(time.Second), "d", failures) != nil {
		t.Fatal("a worker was retried before it reported again")
	}
	if err := m.heartbeat(start.Add(2*time.Second), "mac", "session", 2, beat(serving(1, "d"))); err != nil {
		t.Fatal(err)
	}
	if offer(m, start.Add(2*time.Second), "d", failures) == nil {
		t.Fatal("a recovered worker is never used again")
	}
	if offer(m, start, "another", nil) != nil {
		t.Fatal("a different model was substituted")
	}
}

func TestQuietWorkerGetsNoNewWork(t *testing.T) {
	m := newMembership(testLease, testRetention, 10, 20)
	m.quietAfter = 3 * time.Second
	r := request("mac", "run", 1)
	r.status = serving(4, "d")
	mustRegister(t, m, start, r, "session")
	if offer(m, start.Add(3*time.Second), "d", nil) == nil {
		t.Fatal("a worker that is on time was passed over")
	}
	if offer(m, start.Add(3*time.Second+1), "d", nil) != nil {
		t.Fatal("work went to a worker whose heartbeat is overdue")
	}
	if !m.members["mac"].active() || len(m.members["mac"].attempts) != 1 {
		t.Fatal("an overdue heartbeat ended the session or its running work")
	}
	if err := m.heartbeat(start.Add(4*time.Second), "mac", "session", 2, beat(serving(4, "d"))); err != nil {
		t.Fatal(err)
	}
	if offer(m, start.Add(4*time.Second), "d", nil) == nil {
		t.Fatal("a worker that reported again is not used")
	}
}

func TestLosingAWorkerEndsItsAttempts(t *testing.T) {
	for name, lose := range map[string]func(m *membership){
		"disconnect": func(m *membership) { m.disconnect("mac", "session") },
		"expiry":     func(m *membership) { m.expire(start.Add(testLease + 1)) },
		"leave": func(m *membership) {
			if err := m.leave(start, "mac", "session", 2); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			m := newMembership(testLease, testRetention, 10, 20)
			r := request("mac", "run", 1)
			r.status = serving(2, "d")
			mustRegister(t, m, start, r, "session")
			unclaimed, claimed := offer(m, start, "d", nil), offer(m, start, "d", nil)
			if _, err := m.claim("session", claimed.id); err != nil {
				t.Fatal(err)
			}
			if m.list(start)[0].Available {
				t.Fatal("a worker with every slot reserved is available")
			}
			lose(m)
			for _, current := range []*attempt{unclaimed, claimed} {
				if cause := context.Cause(current.ctx); !errors.Is(cause, errWorkerLost) {
					t.Fatalf("attempt ended with %v", cause)
				}
			}
		})
	}
}

func TestFinishedResultOutlivesItsWorker(t *testing.T) {
	for range 100 {
		ctx, end := context.WithCancelCause(t.Context())
		current := &attempt{ctx: ctx, events: make(chan *tesserav1.RunRequest, 1)}
		current.events <- &tesserav1.RunRequest{Message: &tesserav1.RunRequest_Finished{Finished: &tesserav1.Finished{}}}
		end(errWorkerLost)
		message, err := nextEvent(t.Context(), current)
		if err != nil || message.GetFinished() == nil {
			t.Fatalf("a delivered result was lost: %v", err)
		}
		if _, err := nextEvent(t.Context(), current); !errors.Is(err, errWorkerLost) {
			t.Fatalf("got %v after the last event", err)
		}
	}
}

func TestWaitingForABetterWorkerIsBounded(t *testing.T) {
	m := newMembership(time.Hour, time.Hour, 10, 20)
	for id, speed := range map[workerID]float64{"fast": 100, "slow": 10} {
		r := request(id, "run", 1)
		r.status = serving(1, "d")
		r.status.Speeds = []*tesserav1.Speed{{Concurrency: 1, PromptTokensPerSecond: 1000, GenerationTokensPerSecond: speed}}
		mustRegister(t, m, start, r, sessionID(id))
	}
	wanted := shape{digest: "d", prefixes: []prefix.Boundary{{Key: prefix.Key{1}, Bytes: 40}}, maxTokens: 100}
	place := func(now time.Time, w *waiter) *attempt {
		return m.offer(now, scheduler.FastestFinish, m.candidates(now), w)
	}
	if first := place(start, &waiter{shape: wanted}); first == nil || first.worker != "fast" {
		t.Fatalf("got %+v", first)
	}
	second := &waiter{shape: wanted}
	if early := place(start, second); early != nil {
		t.Fatalf("a request settled for %s although the fast worker is free in a second", early.worker)
	}
	if late := place(start.Add(30*time.Second), second); late == nil || late.worker != "slow" {
		t.Fatalf("a request kept waiting for a worker that never became free: %+v", late)
	}
}

func TestServedModelsDescribeTheSmallestWorker(t *testing.T) {
	m := newMembership(time.Hour, time.Hour, 10, 20)
	for id, worker := range map[workerID]struct {
		digest  string
		context uint32
		saves   bool
	}{"a": {"d1", 8192, false}, "b": {"d1", 4096, true}, "c": {"d1", 32768, false}, "d": {"d2", 2048, false}, "gone": {"d1", 512, true}} {
		r := request(id, "run", 1)
		r.status = serving(1, worker.digest)
		r.status.Models[0].Name, r.status.Models[0].ContextPerSlot, r.status.SavesConversations = "m", worker.context, worker.saves
		mustRegister(t, m, start, r, sessionID(id))
	}
	m.disconnect("gone", "gone")
	want := []ServedModel{{Name: "m", SHA256: "d1", Context: 4096, Workers: 3, SavesConversations: true}, {Name: "m", SHA256: "d2", Context: 2048, Workers: 1}}
	for range 50 {
		if got := m.models(); !slices.Equal(got, want) {
			t.Fatalf("got %+v", got)
		}
	}
}

func TestConversationReturnsToItsWorker(t *testing.T) {
	m := newMembership(time.Hour, time.Hour, 10, 20)
	for _, id := range []workerID{"a", "b"} {
		r := request(id, "run", 1)
		r.status = serving(1, "d")
		r.status.Speeds = []*tesserav1.Speed{{Concurrency: 1, PromptTokensPerSecond: 100, GenerationTokensPerSecond: 50}}
		mustRegister(t, m, start, r, sessionID(id))
	}
	turn := func(contents ...string) shape {
		r := Request{MaxTokens: 10}
		for i, content := range contents {
			r.Messages = append(r.Messages, &tesserav1.ChatMessage{Role: []string{"user", "assistant"}[i%2], Content: content})
		}
		return shapeOf("d", r)
	}
	place := func(s shape) *attempt {
		return m.offer(start, scheduler.FastestFinish, m.candidates(start), &waiter{shape: s})
	}
	long := strings.Repeat("context ", 500)
	first := place(turn(long))
	m.learn(first, &tesserav1.Finished{Outcome: tesserav1.Outcome_OUTCOME_COMPLETED, PromptTokens: 1000, GeneratedTokens: 10})
	m.releaseAttempt(first)
	answered := turn(long, "answer")
	remembered := [][]byte{{1, 2}}
	for _, boundary := range answered.prefixes {
		remembered = append(remembered, boundary.Key[:])
	}
	m.members[first.worker].refreshMemory(remembered)
	if other := place(turn("something else")); other.worker == first.worker {
		t.Fatal("an unrelated request took the worker that rested less")
	} else {
		m.releaseAttempt(other)
	}
	followUp := place(turn(long, "answer", "next question"))
	if followUp.worker != first.worker || followUp.expectedReuse < len(long) || followUp.work.PromptTokens > 20 {
		t.Fatalf("the follow up went to %s expecting to reuse %d bytes", followUp.worker, followUp.expectedReuse)
	}
	for range 30 {
		followUp.ended = false
		m.members[first.worker].attempts[followUp.id] = followUp
		m.learn(followUp, &tesserav1.Finished{Outcome: tesserav1.Outcome_OUTCOME_COMPLETED, PromptTokens: 1000, GeneratedTokens: 10})
	}
	if reuse, _ := m.members[first.worker].reuse.Value(); reuse > 0.25 {
		t.Fatalf("reuse that never happens is still expected with weight %v", reuse)
	}
}

func TestAnAnswerMarksItsWorkerWarmBeforeTheNextHeartbeat(t *testing.T) {
	m := newMembership(time.Hour, time.Hour, 10, 20)
	for _, id := range []workerID{"a", "b"} {
		r := request(id, "run", 1)
		r.status = serving(2, "d")
		r.status.Speeds = []*tesserav1.Speed{{Concurrency: 1, PromptTokensPerSecond: 100, GenerationTokensPerSecond: 50}}
		mustRegister(t, m, start, r, sessionID(id))
	}
	document := strings.Repeat("clause ", 800)
	asking := func(question string) shape {
		return shapeOf("d", Request{MaxTokens: 10, Messages: []*tesserav1.ChatMessage{{Role: "user", Content: document + question}}})
	}
	place := func(s shape) *attempt {
		return m.offer(start, scheduler.FastestFinish, m.candidates(start), &waiter{shape: s})
	}
	first := place(asking("first question"))
	m.learn(first, &tesserav1.Finished{Outcome: tesserav1.Outcome_OUTCOME_COMPLETED, PromptTokens: 1000, GeneratedTokens: 10})
	m.releaseAttempt(first)
	for i := range 5 {
		next := place(asking(fmt.Sprint("question ", i)))
		if next.worker != first.worker || next.expectedReuse < len(document)*2/3 {
			t.Fatalf("question %d went to %s expecting to reuse %d bytes", i, next.worker, next.expectedReuse)
		}
		m.releaseAttempt(next)
	}
	m.members[first.worker].refreshMemory([][]byte{{9}})
	if next := place(asking("after a heartbeat built earlier")); next.worker != first.worker {
		t.Fatal("a heartbeat sent before the answer erased what the answer left on its worker")
	} else {
		m.releaseAttempt(next)
	}
	m.members[first.worker].refreshMemory([][]byte{{9}})
	if next := place(asking("after a later heartbeat")); next.expectedReuse > 0 {
		t.Fatalf("a worker that no longer reports the document is still expected to reuse %d bytes", next.expectedReuse)
	} else {
		m.releaseAttempt(next)
	}
	failed := place(asking("other"))
	m.learn(failed, &tesserav1.Finished{Outcome: tesserav1.Outcome_OUTCOME_FAILED})
	other := asking("other").prefixes
	if _, known := m.members[failed.worker].remembered[other[len(other)-1].Key]; known {
		t.Fatal("a failed answer was recorded as remembered")
	}
}

func TestBackgroundWorkWaitsForAFastWorkerInsteadOfASlowOne(t *testing.T) {
	for _, rest := range []uint32{0, 1} {
		m := newMembership(time.Hour, time.Hour, 10, 20)
		for id, speed := range map[workerID]float64{"fast": 100, "slow": 10} {
			r := request(id, "run", 1)
			r.status = serving(1+rest, "d")
			if id == "fast" {
				r.status.RestSlots = rest
			}
			r.status.Speeds = []*tesserav1.Speed{{Concurrency: 1, PromptTokensPerSecond: 1000, GenerationTokensPerSecond: speed}}
			mustRegister(t, m, start, r, sessionID(id))
		}
		wanted := shape{digest: "d", prefixes: []prefix.Boundary{{Key: prefix.Key{1}, Bytes: 40}}, maxTokens: 100, background: true}
		place := func(now time.Time, w *waiter) *attempt {
			return m.offer(now, scheduler.FastestFinish, m.candidates(now), w)
		}
		if first := place(start, &waiter{shape: wanted}); first == nil || first.worker != "fast" {
			t.Fatalf("rest %d: got %+v", rest, first)
		}
		second := &waiter{shape: wanted}
		if early := place(start, second); early != nil {
			t.Fatalf("rest %d: background work went to %s although the fast worker is free in a second", rest, early.worker)
		}
		if late := place(start.Add(30*time.Second), second); late == nil || late.worker != "slow" {
			t.Fatalf("rest %d: background work kept waiting for a worker that never became free: %+v", rest, late)
		}
		if got := m.members["fast"].workInUse(); got != 1 {
			t.Fatalf("rest %d: the fast worker runs %d background requests, want 1", rest, got)
		}
	}
}
