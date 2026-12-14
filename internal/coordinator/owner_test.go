package coordinator

import (
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
	"github.com/darved2305/Tessera/internal/prefix"
	"github.com/darved2305/Tessera/internal/scheduler"
)

func leaving(slots uint32, digest string, generation float64, left time.Duration) *tesserav1.WorkerStatus {
	status := serving(slots, digest)
	status.Speeds = []*tesserav1.Speed{{Concurrency: 1, PromptTokensPerSecond: 1000, GenerationTokensPerSecond: generation}}
	if left >= 0 {
		ms := uint64(left.Milliseconds())
		status.LeavesInMs = &ms
	}
	return status
}

func placeAt(m *membership, now time.Time, s shape) *attempt {
	placed := m.offer(now, scheduler.FastestFinish, m.candidates(now), &waiter{shape: s})
	if placed != nil {
		m.releaseAttempt(placed)
	}
	return placed
}

func question(maxTokens int) shape {
	return shape{digest: "d", prefixes: []prefix.Boundary{{Key: prefix.Key{1}, Bytes: 40}}, maxTokens: maxTokens}
}

func TestEndTimeKeepsWorkThatWouldRunPastIt(t *testing.T) {
	m := newMembership(time.Hour, time.Hour, 10, 20)
	lent := request("lent", "run", 1)
	lent.status = leaving(1, "d", 100, 10*time.Second)
	home := request("home", "run", 1)
	home.status = leaving(1, "d", 10, -1)
	mustRegister(t, m, start, lent, "lent")
	mustRegister(t, m, start, home, "home")

	for name, test := range map[string]struct {
		at   time.Duration
		ask  shape
		want workerID
	}{
		"the longest answer fits":                   {0, question(500), "lent"},
		"the longest answer would run past it":      {0, question(2000), "home"},
		"less time is left later":                   {6 * time.Second, question(500), "home"},
		"a short answer still fits late":            {9 * time.Second, question(50), "lent"},
		"nothing is placed at the end time":         {10 * time.Second, question(1), "home"},
		"nothing is placed after the end time":      {time.Hour, question(1), "home"},
		"an answer without a limit is never risked": {0, question(0), "home"},
	} {
		t.Run(name, func(t *testing.T) {
			placed := placeAt(m, start.Add(test.at), test.ask)
			if placed == nil || placed.worker != test.want {
				t.Fatalf("placed on %+v, want %s", placed, test.want)
			}
		})
	}
}

func TestEndTimeFollowsTheLatestHeartbeat(t *testing.T) {
	m := newMembership(time.Hour, time.Hour, 10, 20)
	lent := request("lent", "run", 1)
	lent.status = leaving(1, "d", 100, 5*time.Second)
	mustRegister(t, m, start, lent, "lent")
	if placeAt(m, start, question(2000)) != nil {
		t.Fatal("a 20 second answer was placed on a worker leaving in 5 seconds")
	}
	// The owner extends the loan. The new time left counts from when the
	// coordinator heard it, whatever the worker's clock says.
	if err := m.heartbeat(start.Add(4*time.Second), "lent", "lent", 2, beat(leaving(1, "d", 100, time.Minute))); err != nil {
		t.Fatal(err)
	}
	if placed := placeAt(m, start.Add(4*time.Second), question(2000)); placed == nil {
		t.Fatal("an extended loan still refused the work")
	}
	if placed := placeAt(m, start.Add(4*time.Second+45*time.Second), question(2000)); placed != nil {
		t.Fatal("work was placed 15 seconds before the end although it takes 20")
	}
	// The owner removes the end time altogether.
	if err := m.heartbeat(start.Add(50*time.Second), "lent", "lent", 3, beat(leaving(1, "d", 100, -1))); err != nil {
		t.Fatal(err)
	}
	if placed := placeAt(m, start.Add(55*time.Second), question(2000)); placed == nil {
		t.Fatal("a worker without an end time refused work")
	}
}

func TestEngineContextBoundsTheLongestAnswer(t *testing.T) {
	m := newMembership(time.Hour, time.Hour, 10, 20)
	lent := request("lent", "run", 1)
	lent.status = leaving(1, "d", 100, 10*time.Second)
	lent.status.Models[0].ContextPerSlot = 300
	mustRegister(t, m, start, lent, "lent")
	// The engine cannot write more than 300 tokens, three seconds at this
	// speed, whatever limit the request carries.
	for _, limit := range []int{0, 5000} {
		if placeAt(m, start, question(limit)) == nil {
			t.Fatalf("a limit of %d was not bounded by the engine context", limit)
		}
	}
}

func TestHugeTimeLeftIsHandled(t *testing.T) {
	m := newMembership(time.Hour, time.Hour, 10, 20)
	lent := request("lent", "run", 1)
	lent.status = leaving(1, "d", 100, 0)
	huge := ^uint64(0)
	lent.status.LeavesInMs = &huge
	mustRegister(t, m, start, lent, "lent")
	if placeAt(m, start, question(100)) == nil {
		t.Fatal("the largest possible time left overflowed into the past")
	}
}

func TestOnlyApprovedModelsGetRequests(t *testing.T) {
	m := newMembership(time.Hour, time.Hour, 10, 20)
	m.approvals = Approvals{Enforced: true, Names: map[string]string{"good": "approved"}}
	for id, digest := range map[workerID]string{"rogue": "bad", "honest": "good"} {
		r := request(id, "run", 1)
		r.status = serving(2, digest)
		r.status.Models[0].Name = string(id) + ".gguf"
		mustRegister(t, m, start, r, sessionID(id))
	}
	if placed := offer(m, start, "bad", nil); placed != nil {
		t.Fatalf("an unapproved model was offered to %s", placed.worker)
	}
	if placed := offer(m, start, "good", nil); placed == nil || placed.worker != "honest" {
		t.Fatalf("got %+v", placed)
	}
	models := m.models(false)
	if len(models) != 1 || models[0].Sha256 != "good" {
		t.Fatalf("listed %v", models)
	}
	if all := m.models(true); len(all) != 2 {
		t.Fatalf("listed %v", all)
	}
	for _, worker := range m.list(start) {
		want := map[string][]string{"rogue": {"rogue.gguf@bad"}}[worker.WorkerId]
		if !slices.Equal(worker.UnapprovedModels, want) {
			t.Fatalf("%s lists %v as unapproved", worker.WorkerId, worker.UnapprovedModels)
		}
	}
	m.approvals = Approvals{Enforced: true}
	if placed := offer(m, start, "good", nil); placed != nil {
		t.Fatal("an empty approved list still let a model through")
	}
	m.approvals = Approvals{}
	if placed := offer(m, start, "bad", nil); placed == nil {
		t.Fatal("a coordinator without approvals refused a model")
	}
}

func TestApprovalChangesTakeEffectAndFailuresKeepTheList(t *testing.T) {
	current := Approvals{Enforced: true, Names: map[string]string{"good": "approved"}}
	var readErr error
	c, err := New(Config{HeartbeatInterval: time.Second, LeaseTimeout: testLease, Retention: testRetention, RegistrationTimeout: time.Second,
		ShutdownTimeout: time.Second, MaxWorkers: 10, MaxQueue: 10, MaxAttempts: 2, LearningWindow: 20, Policy: scheduler.FastestFinish,
		QueueTimeout: time.Second, OfferTimeout: time.Second, Approvals: func() (Approvals, error) { return current, readErr }}, discard())
	if err != nil {
		t.Fatal(err)
	}
	for id, digest := range map[workerID]string{"rogue": "bad", "honest": "good"} {
		r := request(id, "run", 1)
		r.status = serving(1, digest)
		r.status.Models[0].Name = "shared.gguf"
		mustRegister(t, c.members, time.Now(), r, sessionID(id))
	}
	if digest, err := c.resolveModel("shared.gguf"); err != nil || digest != "good" {
		t.Fatalf("a name served by an approved and an unapproved file resolved to %q, %v", digest, err)
	}
	if _, err := c.resolveModel("bad"); !errors.Is(err, ErrNotApproved) {
		t.Fatalf("an unapproved digest gave %v", err)
	}
	if _, err := c.resolveModel("missing"); !errors.Is(err, ErrNoWorker) {
		t.Fatalf("a missing model gave %v", err)
	}

	readErr = errors.New("damaged record")
	current = Approvals{}
	c.refreshApprovals()
	if _, err := c.resolveModel("bad"); !errors.Is(err, ErrNotApproved) {
		t.Fatal("a failed read opened the cluster to every model")
	}
	readErr = nil
	c.refreshApprovals()
	if digest, err := c.resolveModel("bad"); err != nil || digest != "bad" {
		t.Fatalf("turning approvals off still refused the model: %v", err)
	}

	broken := Config{HeartbeatInterval: time.Second, LeaseTimeout: testLease, Retention: testRetention, RegistrationTimeout: time.Second,
		ShutdownTimeout: time.Second, MaxWorkers: 10, MaxQueue: 10, MaxAttempts: 2, LearningWindow: 20, Policy: scheduler.FastestFinish,
		QueueTimeout: time.Second, OfferTimeout: time.Second, Approvals: func() (Approvals, error) { return Approvals{}, errors.New("unreadable") }}
	if _, err := New(broken, discard()); err == nil {
		t.Fatal("a coordinator started with an unreadable approved list")
	}
}

func TestUnapprovedModelIsReportedWhenItAppears(t *testing.T) {
	var logs strings.Builder
	approvals := Approvals{Enforced: true, Names: map[string]string{}}
	c, err := New(Config{HeartbeatInterval: time.Second, LeaseTimeout: testLease, Retention: testRetention, RegistrationTimeout: time.Second,
		ShutdownTimeout: time.Second, MaxWorkers: 10, MaxQueue: 10, MaxAttempts: 2, LearningWindow: 20, Policy: scheduler.FastestFinish,
		QueueTimeout: time.Second, OfferTimeout: time.Second, Approvals: func() (Approvals, error) { return approvals, nil }},
		slog.New(slog.NewTextHandler(&logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	// A real worker registers before its engine has loaded the model.
	r := request("mac", "run", 1)
	r.status = &tesserav1.WorkerStatus{Health: tesserav1.RuntimeHealth_RUNTIME_HEALTH_STARTING}
	if err := c.register(r, "s", 1, make(chan attemptID, 1), func(error) {}); err != nil {
		t.Fatal(err)
	}
	c.warnUnapproved("mac")
	warnings := func() int { return strings.Count(logs.String(), "not approved") }
	if warnings() != 0 {
		t.Fatalf("warned before any model was reported: %s", logs.String())
	}
	loaded := serving(1, strings.Repeat("ab", 32))
	for sequence := uint64(2); sequence < 5; sequence++ {
		heartbeat := &tesserav1.ConnectRequest{Sequence: sequence, SessionId: "s", Message: &tesserav1.ConnectRequest_Heartbeat{Heartbeat: beat(loaded)}}
		if err := c.apply("mac", "s", heartbeat); err != nil {
			t.Fatal(err)
		}
	}
	if warnings() != 1 {
		t.Fatalf("an unapproved model that appeared in heartbeats gave %d warnings: %s", warnings(), logs.String())
	}
	approvals = Approvals{Enforced: true, Names: map[string]string{strings.Repeat("ab", 32): "m"}}
	c.refreshApprovals()
	approvals = Approvals{Enforced: true, Names: map[string]string{}}
	c.refreshApprovals()
	if warnings() != 2 {
		t.Fatalf("revoking the model gave %d warnings in total: %s", warnings(), logs.String())
	}
}
