package coordinator

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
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
	m := newMembership(testLease, testRetention, 10)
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
	m := newMembership(testLease, testRetention, 10)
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
	m := newMembership(testLease, testRetention, 10)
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
	m := newMembership(testLease, testRetention, 10)
	mustRegister(t, m, start, request("mac", "run-1", 7), "first")
	m.disconnect("mac", "first")
	mustRegister(t, m, start, request("mac", "run-2", 1), "second")
}

func TestLateHeartbeatCannotReviveSession(t *testing.T) {
	m := newMembership(testLease, testRetention, 10)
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
	m := newMembership(testLease, testRetention, 10)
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
	m := newMembership(testLease, testRetention, 10)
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
			m := newMembership(testLease, testRetention, 10)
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
	m := newMembership(testLease, testRetention, 2)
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
	c, err := New(Config{HeartbeatInterval: time.Second, LeaseTimeout: time.Minute, Retention: time.Minute, MaxQueue: 4, MaxAttempts: 2, QueueTimeout: time.Minute, OfferTimeout: time.Second, RegistrationTimeout: 5 * time.Second, ShutdownTimeout: 5 * time.Second, MaxWorkers: 10}, discard())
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

func TestSlotStaysReservedUntilWorkerConfirmsRelease(t *testing.T) {
	m := newMembership(testLease, testRetention, 10)
	r := request("mac", "run", 1)
	r.status = serving(1, "d")
	mustRegister(t, m, start, r, "session")
	if m.offer(start, "another model", nil) != nil {
		t.Fatal("a worker was offered a model it does not serve")
	}
	first := m.offer(start, "d", nil)
	if first == nil || m.offer(start, "d", nil) != nil {
		t.Fatal("one slot must accept exactly one attempt")
	}
	if _, err := m.claim("session", first.id); err != nil {
		t.Fatal(err)
	}
	m.closeAttempt(first, errCallerDone)
	if m.offer(start, "d", nil) != nil {
		t.Fatal("a cancelled attempt gave up its slot before the worker released it")
	}
	if err := m.heartbeat(start, "mac", "session", 2, beat(serving(1, "d"), string(first.id))); err != nil {
		t.Fatal(err)
	}
	if m.offer(start, "d", nil) != nil {
		t.Fatal("the slot was reused while the worker still reports the attempt")
	}
	if err := m.heartbeat(start, "mac", "session", 3, beat(serving(1, "d"))); err != nil {
		t.Fatal(err)
	}
	if m.offer(start, "d", nil) == nil {
		t.Fatal("the released slot is still reserved")
	}
}

func TestClaimsAreFenced(t *testing.T) {
	m := newMembership(testLease, testRetention, 10)
	r := request("mac", "run", 1)
	r.status = serving(4, "d")
	mustRegister(t, m, start, r, "old")
	stale := m.offer(start, "d", nil)
	r.attempt = 2
	mustRegister(t, m, start, r, "new")
	_, err := m.claim("old", stale.id)
	expectError(t, err, errSessionNotActive)
	_, err = m.claim("new", stale.id)
	expectError(t, err, errAttemptClosed)
	if cause := context.Cause(stale.ctx); !errors.Is(cause, errWorkerLost) {
		t.Fatalf("the replaced session left its attempt with %v", cause)
	}

	late := m.offer(start, "d", nil)
	m.closeAttempt(late, errOfferExpired)
	_, err = m.claim("new", late.id)
	expectError(t, err, errAttemptClosed)
	current := m.offer(start, "d", nil)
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
	m := newMembership(testLease, testRetention, 10)
	r := request("mac", "run", 1)
	r.status = serving(1, "d")
	mustRegister(t, m, start, r, "session")
	failures := map[sessionID]time.Time{"session": start.Add(time.Second)}
	if m.offer(start.Add(time.Second), "d", failures) != nil {
		t.Fatal("a worker was retried before it reported again")
	}
	if err := m.heartbeat(start.Add(2*time.Second), "mac", "session", 2, beat(serving(1, "d"))); err != nil {
		t.Fatal(err)
	}
	if m.offer(start.Add(2*time.Second), "d", failures) == nil {
		t.Fatal("a recovered worker is never used again")
	}
	if m.offer(start, "another", nil) != nil {
		t.Fatal("a different model was substituted")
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
			m := newMembership(testLease, testRetention, 10)
			r := request("mac", "run", 1)
			r.status = serving(2, "d")
			mustRegister(t, m, start, r, "session")
			unclaimed, claimed := m.offer(start, "d", nil), m.offer(start, "d", nil)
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
