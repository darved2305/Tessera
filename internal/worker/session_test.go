package worker

import (
	"context"
	"log/slog"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
	"github.com/darved2305/Tessera/internal/coordinator"
	"github.com/darved2305/Tessera/internal/scheduler"
)

const (
	lease          = 6 * time.Second
	duplicateGrace = 30 * time.Second
	maxRetryDelay  = 10 * time.Second
)

var testTiming = Timing{
	RegistrationTimeout: 10 * time.Second,
	DuplicateTimeout:    duplicateGrace,
	Retry:               Backoff{Base: 250 * time.Millisecond, Max: maxRetryDelay},
}

func discard() *slog.Logger { return slog.New(slog.DiscardHandler) }

type cluster struct {
	coordinator *coordinator.Coordinator
	stop        func()
}

func startCluster(t *testing.T, wire *network) *cluster {
	t.Helper()
	return startClusterWith(t, wire, scheduler.FastestFinish, 30*time.Second)
}

func startClusterWith(t *testing.T, wire *network, policy scheduler.Policy, queue time.Duration) *cluster {
	t.Helper()
	c, err := coordinator.New(coordinator.Config{
		HeartbeatInterval: 2 * time.Second, LeaseTimeout: lease, Retention: time.Hour, RegistrationTimeout: 5 * time.Second, ShutdownTimeout: 5 * time.Second, MaxWorkers: 10, MaxQueue: 100, MaxAttempts: 2, LearningWindow: 20, Policy: policy, QueueTimeout: queue, OfferTimeout: 5 * time.Second, MaxHeadStart: 20 * time.Second, MaxHold: time.Minute, KeptTurns: 50, RereadTokens: 5,
	}, discard())
	if err != nil {
		t.Fatal(err)
	}
	listener := bufconn.Listen(1 << 20)
	ctx, cancel := context.WithCancel(t.Context())
	finished := make(chan error, 1)
	go func() { finished <- c.Serve(ctx, listener) }()
	wire.attach(listener)
	return &cluster{coordinator: c, stop: func() {
		cancel()
		if err := <-finished; err != nil {
			t.Error(err)
		}
	}}
}

func (c *cluster) workers(t *testing.T) map[string]*tesserav1.Worker {
	t.Helper()
	response, err := c.coordinator.ListWorkers(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	workers := make(map[string]*tesserav1.Worker)
	for _, worker := range response.Workers {
		workers[worker.WorkerId] = worker
	}
	return workers
}

func (c *cluster) expect(t *testing.T, id string, want tesserav1.SessionState) *tesserav1.Worker {
	t.Helper()
	synctest.Wait()
	worker := c.workers(t)[id]
	if worker.GetState() != want {
		t.Fatalf("%s is %v, want %v", id, worker.GetState(), want)
	}
	return worker
}

type testWorker struct {
	link     *link
	released atomic.Int32
	cancel   context.CancelFunc
	finished chan error
}

func startWorker(t *testing.T, wire *network, id, instance string, options ...func(*link)) *testWorker {
	t.Helper()
	ctx, cancel := context.WithCancelCause(t.Context())
	return startWorkerIn(t, ctx, cancel, wire, id, instance, options...)
}

func startWorkerIn(t *testing.T, ctx context.Context, cancel context.CancelCauseFunc, wire *network, id, instance string, options ...func(*link)) *testWorker {
	t.Helper()
	w := &testWorker{cancel: func() { cancel(nil) }, finished: make(chan error, 1)}
	w.link = &link{
		address: "passthrough:coordinator",
		dialOptions: []grpc.DialOption{
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(ctx context.Context, address string) (net.Conn, error) { return wire.dial(ctx, address) }),
		},
		register: &tesserav1.Register{
			ProtocolVersion: tesserav1.ProtocolVersion,
			WorkerId:        id,
			InstanceId:      instance,
			Hardware:        &tesserav1.Hardware{},
			Runtime:         &tesserav1.Runtime{},
		},
		board:   newStatusBoard(&tesserav1.WorkerStatus{Health: tesserav1.RuntimeHealth_RUNTIME_HEALTH_READY, TotalSlots: 1}),
		release: func() { w.released.Add(1) },
		timing:  testTiming,
		logger:  discard(),
	}
	w.link.work = newExecutor(w.link.board, discard())
	for _, option := range options {
		option(w.link)
	}
	go func() { w.finished <- w.link.maintain(ctx) }()
	return w
}

func (w *testWorker) leave(t *testing.T) {
	t.Helper()
	w.cancel()
	if err := <-w.finished; err != nil {
		t.Fatal(err)
	}
}

const (
	connected    = tesserav1.SessionState_SESSION_STATE_CONNECTED
	draining     = tesserav1.SessionState_SESSION_STATE_DRAINING
	disconnected = tesserav1.SessionState_SESSION_STATE_DISCONNECTED
	expired      = tesserav1.SessionState_SESSION_STATE_EXPIRED
)

func TestThreeWorkersJoinAndOneDisconnects(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var shared, failing network
		c := startCluster(t, &shared)
		defer c.stop()
		failing.attach(shared.listener)
		a, b, lost := startWorker(t, &shared, "a", "1"), startWorker(t, &shared, "b", "1"), startWorker(t, &failing, "lost", "1")
		for _, id := range []string{"a", "b", "lost"} {
			c.expect(t, id, connected)
		}
		failing.disconnect()
		c.expect(t, "lost", disconnected)
		time.Sleep(time.Minute)
		c.expect(t, "a", connected)
		c.expect(t, "b", connected)
		for _, w := range []*testWorker{a, b, lost} {
			w.leave(t)
		}
		if remaining := c.workers(t); len(remaining) != 1 || remaining["lost"] == nil {
			t.Fatalf("unexpected members after leaving: %v", remaining)
		}
	})
}

func TestWorkerReconnectsAfterInterruption(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var wire network
		c := startCluster(t, &wire)
		defer c.stop()
		listener := wire.listener
		w := startWorker(t, &wire, "mac", "1")
		first := c.expect(t, "mac", connected)

		wire.disconnect()
		time.Sleep(2 * time.Minute)
		if dials := wire.dialCount(); dials < 10 || dials > 35 {
			t.Fatalf("made %d connection attempts in two minutes", dials)
		}
		wire.attach(listener)
		time.Sleep(maxRetryDelay)
		second := c.expect(t, "mac", connected)
		if first.SessionId == second.SessionId {
			t.Fatal("the old session was reused")
		}
		w.leave(t)
	})
}

func TestStalledNetworkExpiresThenRecovers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var wire network
		c := startCluster(t, &wire)
		defer c.stop()
		w := startWorker(t, &wire, "mac", "1")
		first := c.expect(t, "mac", connected)
		listener := wire.listener
		wire.stall()
		wire.attach(nil)
		time.Sleep(lease + time.Second)
		if state := c.workers(t)["mac"].State; state != expired && state != disconnected {
			t.Fatalf("stalled worker is %v", state)
		}
		wire.attach(listener)
		time.Sleep(2 * maxRetryDelay)
		if second := c.expect(t, "mac", connected); second.SessionId == first.SessionId {
			t.Fatal("the expired session was revived")
		}
		w.leave(t)
	})
}

func TestWorkersRejoinRestartedCoordinator(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var wire network
		first := startCluster(t, &wire)
		w := startWorker(t, &wire, "mac", "1")
		first.expect(t, "mac", connected)
		wire.attach(nil)
		first.stop()
		time.Sleep(time.Minute)

		second := startCluster(t, &wire)
		defer second.stop()
		time.Sleep(maxRetryDelay)
		second.expect(t, "mac", connected)
		w.leave(t)
	})
}

func TestDuplicateWorkerGivesUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var wire network
		c := startCluster(t, &wire)
		defer c.stop()
		original := startWorker(t, &wire, "mac", "1")
		session := c.expect(t, "mac", connected).SessionId
		duplicate := startWorker(t, &wire, "mac", "2")
		started := time.Now()
		if err := <-duplicate.finished; status.Code(err) != codes.AlreadyExists {
			t.Fatalf("duplicate ended with %v", err)
		}
		if waited := time.Since(started); waited < duplicateGrace || waited > duplicateGrace+2*maxRetryDelay {
			t.Fatalf("duplicate gave up after %v", waited)
		}
		if c.expect(t, "mac", connected).SessionId != session {
			t.Fatal("the duplicate replaced the running worker")
		}
		duplicate.cancel()
		original.leave(t)
	})
}

func TestRestartedWorkerTakesOverAfterLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var lost, wire network
		c := startCluster(t, &wire)
		defer c.stop()
		lost.attach(wire.listener)
		crashed := startWorker(t, &lost, "mac", "1")
		first := c.expect(t, "mac", connected)
		lost.stall()
		lost.attach(nil)
		restarted := startWorker(t, &wire, "mac", "2")
		if c.expect(t, "mac", connected).SessionId != first.SessionId {
			t.Fatal("a second process took over a live lease")
		}
		time.Sleep(duplicateGrace)
		if c.expect(t, "mac", connected).SessionId == first.SessionId {
			t.Fatal("the restarted worker never took over")
		}
		crashed.leave(t)
		restarted.leave(t)
	})
}

func TestDrainHoldsMembershipUntilResourcesAreReleased(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var wire network
		c := startCluster(t, &wire)
		defer c.stop()
		w := startWorker(t, &wire, "mac", "1")
		c.expect(t, "mac", connected)
		finishWork := make(chan struct{})
		w.link.release = func() {
			<-finishWork
			w.released.Add(1)
		}
		w.cancel()
		time.Sleep(5 * lease)
		if worker := c.expect(t, "mac", draining); worker.Available {
			t.Fatal("a draining worker is available")
		}
		close(finishWork)
		if err := <-w.finished; err != nil {
			t.Fatal(err)
		}
		if len(c.workers(t)) != 0 || w.released.Load() != 1 {
			t.Fatalf("%d members remain after %d releases", len(c.workers(t)), w.released.Load())
		}
	})
}

func TestHealthChangeIsReportedImmediately(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var wire network
		c := startCluster(t, &wire)
		defer c.stop()
		w := startWorker(t, &wire, "mac", "1")
		c.expect(t, "mac", connected)
		w.link.board.update(func(status *tesserav1.WorkerStatus) {
			status.Health = tesserav1.RuntimeHealth_RUNTIME_HEALTH_FAILED
		})
		if worker := c.expect(t, "mac", connected); worker.Available {
			t.Fatal("a failed runtime is still available")
		}
		w.leave(t)
	})
}

func TestShutdownWhileDisconnected(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := startWorker(t, &network{}, "mac", "1")
		time.Sleep(time.Minute)
		started := time.Now()
		w.leave(t)
		if time.Since(started) != 0 {
			t.Fatal("shutdown waited for a retry")
		}
	})
}

func TestUnsupportedProtocolIsPermanent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var wire network
		c := startCluster(t, &wire)
		defer c.stop()
		w := startWorker(t, &network{}, "mac", "1")
		w.leave(t)
		w.link.register.ProtocolVersion = 99
		w.link.dialOptions = append(w.link.dialOptions, grpc.WithContextDialer(wire.dial))
		if err := w.link.maintain(t.Context()); status.Code(err) != codes.FailedPrecondition || wire.dialCount() != 1 {
			t.Fatalf("got %v after %d attempts", err, wire.dialCount())
		}
	})
}
