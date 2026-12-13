package coordinator

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
)

type (
	workerID   string
	instanceID string
	sessionID  string
)

var (
	errDuplicateWorker  = errors.New("worker identity is in use by another running process")
	errStaleConnection  = errors.New("a newer connection from this worker was already accepted")
	errClusterFull      = errors.New("coordinator has reached its worker limit")
	errSessionReplaced  = errors.New("session was replaced by a newer connection")
	errSessionExpired   = errors.New("session expired after missed heartbeats")
	errSessionNotActive = errors.New("session is not active")
	errStaleSequence    = errors.New("message sequence was already processed")
)

type registration struct {
	worker    workerID
	instance  instanceID
	attempt   uint64
	simulated bool
	hardware  *tesserav1.Hardware
	runtime   *tesserav1.Runtime
	status    *tesserav1.WorkerStatus
}

type member struct {
	registration
	session       sessionID
	state         tesserav1.SessionState
	lastSequence  uint64
	registeredAt  time.Time
	lastHeartbeat time.Time
	lastAssigned  time.Time
	fence         context.CancelCauseFunc
	attempts      map[attemptID]*attempt
	offers        chan attemptID
}

type membership struct {
	leaseTimeout time.Duration
	retention    time.Duration
	limit        int
	members      map[workerID]*member
}

func newMembership(leaseTimeout, retention time.Duration, limit int) *membership {
	return &membership{
		leaseTimeout: leaseTimeout,
		retention:    retention,
		limit:        limit,
		members:      make(map[workerID]*member),
	}
}

func (m *member) active() bool {
	return m.state == tesserav1.SessionState_SESSION_STATE_CONNECTED ||
		m.state == tesserav1.SessionState_SESSION_STATE_DRAINING
}

func (m *member) available() bool {
	return m.state == tesserav1.SessionState_SESSION_STATE_CONNECTED &&
		m.status.GetHealth() == tesserav1.RuntimeHealth_RUNTIME_HEALTH_READY &&
		int(m.status.GetTotalSlots()) > len(m.attempts)
}

func (m *membership) register(now time.Time, request registration, session sessionID, sequence uint64, offers chan attemptID, fence context.CancelCauseFunc) error {
	existing := m.members[request.worker]
	if existing != nil {
		m.expireIfOverdue(now, existing)
		sameInstance := existing.instance == request.instance
		if sameInstance && request.attempt <= existing.attempt {
			return errStaleConnection
		}
		if !sameInstance && existing.active() {
			return errDuplicateWorker
		}
	} else if len(m.members) >= m.limit && !m.evictInactive() {
		return errClusterFull
	}
	if existing != nil && existing.active() {
		existing.fence(errSessionReplaced)
		existing.abandonAttempts(errWorkerLost)
	}
	m.members[request.worker] = &member{
		registration:  request,
		session:       session,
		state:         tesserav1.SessionState_SESSION_STATE_CONNECTED,
		lastSequence:  sequence,
		registeredAt:  now,
		lastHeartbeat: now,
		fence:         fence,
		attempts:      make(map[attemptID]*attempt),
		offers:        offers,
	}
	return nil
}

func (m *membership) heartbeat(now time.Time, worker workerID, session sessionID, sequence uint64, heartbeat *tesserav1.Heartbeat) error {
	current, err := m.advance(now, worker, session, sequence)
	if err != nil {
		return err
	}
	current.lastHeartbeat = now
	current.status = heartbeat.Status
	current.reconcile(heartbeat.ActiveAttempts)
	return nil
}

func (m *membership) drain(now time.Time, worker workerID, session sessionID, sequence uint64) error {
	current, err := m.advance(now, worker, session, sequence)
	if err != nil {
		return err
	}
	current.state = tesserav1.SessionState_SESSION_STATE_DRAINING
	return nil
}

func (m *membership) leave(now time.Time, worker workerID, session sessionID, sequence uint64) error {
	current, err := m.advance(now, worker, session, sequence)
	if err != nil {
		return err
	}
	current.abandonAttempts(errWorkerLost)
	delete(m.members, worker)
	return nil
}

func (m *membership) disconnect(worker workerID, session sessionID) bool {
	current := m.members[worker]
	if current == nil || current.session != session || !current.active() {
		return false
	}
	current.state = tesserav1.SessionState_SESSION_STATE_DISCONNECTED
	current.abandonAttempts(errWorkerLost)
	return true
}

func (m *membership) expire(now time.Time) []workerID {
	var expired []workerID
	for id, current := range m.members {
		if m.expireIfOverdue(now, current) {
			expired = append(expired, id)
		}
		if !current.active() && now.Sub(current.lastHeartbeat) > m.retention {
			delete(m.members, id)
		}
	}
	slices.Sort(expired)
	return expired
}

func (m *membership) list(now time.Time) []*tesserav1.Worker {
	workers := make([]*tesserav1.Worker, 0, len(m.members))
	for id, current := range m.members {
		m.expireIfOverdue(now, current)
		workers = append(workers, &tesserav1.Worker{
			WorkerId:           string(id),
			SessionId:          string(current.session),
			State:              current.state,
			Available:          current.available(),
			Simulated:          current.simulated,
			Hardware:           current.hardware,
			Runtime:            current.runtime,
			Status:             current.status,
			ReservedSlots:      uint32(len(current.attempts)),
			LastHeartbeatAgeMs: uint64(now.Sub(current.lastHeartbeat).Milliseconds()),
			SessionAgeMs:       uint64(now.Sub(current.registeredAt).Milliseconds()),
		})
	}
	slices.SortFunc(workers, func(a, b *tesserav1.Worker) int {
		return strings.Compare(a.WorkerId, b.WorkerId)
	})
	return workers
}

func (m *membership) advance(now time.Time, worker workerID, session sessionID, sequence uint64) (*member, error) {
	current := m.members[worker]
	if current == nil || current.session != session {
		return nil, errSessionNotActive
	}
	if m.expireIfOverdue(now, current) {
		return nil, errSessionExpired
	}
	if !current.active() {
		return nil, errSessionNotActive
	}
	if sequence <= current.lastSequence {
		return nil, errStaleSequence
	}
	current.lastSequence = sequence
	return current, nil
}

func (m *membership) expireIfOverdue(now time.Time, current *member) bool {
	if !current.active() || now.Sub(current.lastHeartbeat) <= m.leaseTimeout {
		return false
	}
	current.state = tesserav1.SessionState_SESSION_STATE_EXPIRED
	current.fence(errSessionExpired)
	current.abandonAttempts(errWorkerLost)
	return true
}

func (m *membership) evictInactive() bool {
	var oldest *member
	for _, candidate := range m.members {
		if candidate.active() {
			continue
		}
		if oldest == nil || candidate.lastHeartbeat.Before(oldest.lastHeartbeat) {
			oldest = candidate
		}
	}
	if oldest == nil {
		return false
	}
	delete(m.members, oldest.worker)
	return true
}
