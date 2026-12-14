package coordinator

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
	"github.com/darved2305/Tessera/internal/scheduler"
)

func discard() *slog.Logger { return slog.New(slog.DiscardHandler) }

type testServer struct {
	coordinator *Coordinator
	connection  *grpc.ClientConn
	stop        func()
}

func serve(t *testing.T) *testServer {
	t.Helper()
	c, err := New(Config{HeartbeatInterval: 2 * time.Second, LeaseTimeout: testLease, Retention: testRetention, RegistrationTimeout: 5 * time.Second, ShutdownTimeout: 5 * time.Second, MaxWorkers: 10, MaxQueue: 100, MaxAttempts: 2, LearningWindow: 20, Policy: scheduler.FastestFinish, QueueTimeout: 30 * time.Second, OfferTimeout: 5 * time.Second}, discard())
	if err != nil {
		t.Fatal(err)
	}
	listener := bufconn.Listen(1 << 20)
	ctx, cancel := context.WithCancel(t.Context())
	finished := make(chan error, 1)
	go func() { finished <- c.Serve(ctx, listener) }()
	connection, err := grpc.NewClient("passthrough:coordinator",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	return &testServer{coordinator: c, connection: connection, stop: func() {
		connection.Close()
		cancel()
		if err := <-finished; err != nil {
			t.Error(err)
		}
	}}
}

func (s *testServer) open(t *testing.T) tesserav1.WorkerService_ConnectClient {
	t.Helper()
	stream, err := tesserav1.NewWorkerServiceClient(s.connection).Connect(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return stream
}

func (s *testServer) state(t *testing.T) tesserav1.SessionState {
	t.Helper()
	response, err := tesserav1.NewClusterServiceClient(s.connection).ListWorkers(t.Context(), &tesserav1.ListWorkersRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if len(response.Workers) != 1 {
		t.Fatalf("got %d workers, want 1", len(response.Workers))
	}
	return response.Workers[0].State
}

func registerMessage(instance string, attempt uint64) *tesserav1.ConnectRequest {
	return &tesserav1.ConnectRequest{Sequence: 1, Message: &tesserav1.ConnectRequest_Register{Register: &tesserav1.Register{
		ProtocolVersion:   tesserav1.ProtocolVersion,
		WorkerId:          "mac",
		InstanceId:        instance,
		ConnectionAttempt: attempt,
		Hardware:          &tesserav1.Hardware{},
		Runtime:           &tesserav1.Runtime{},
		Status:            ready(1),
	}}}
}

func heartbeatMessage(session string, sequence uint64) *tesserav1.ConnectRequest {
	return &tesserav1.ConnectRequest{SessionId: session, Sequence: sequence,
		Message: &tesserav1.ConnectRequest_Heartbeat{Heartbeat: &tesserav1.Heartbeat{Status: ready(1)}}}
}

func mustSend(t *testing.T, stream tesserav1.WorkerService_ConnectClient, message *tesserav1.ConnectRequest) {
	t.Helper()
	if err := stream.Send(message); err != nil {
		t.Fatal(err)
	}
}

func join(t *testing.T, stream tesserav1.WorkerService_ConnectClient, instance string, attempt uint64) string {
	t.Helper()
	mustSend(t, stream, registerMessage(instance, attempt))
	response, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if response.GetRegistered().GetLeaseTimeoutMs() != uint64(testLease.Milliseconds()) {
		t.Fatalf("unexpected registration response: %v", response)
	}
	return response.SessionId
}

func expectEnd(t *testing.T, stream tesserav1.WorkerService_ConnectClient, want codes.Code) {
	t.Helper()
	for {
		_, err := stream.Recv()
		if err == nil {
			continue
		}
		if got := status.Code(err); got != want {
			t.Fatalf("stream ended with %v, want %v", err, want)
		}
		return
	}
}

func TestSilentWorkerExpires(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := serve(t)
		defer server.stop()
		stream := server.open(t)
		session := join(t, stream, "run", 1)
		for sequence := range uint64(5) {
			time.Sleep(2 * time.Second)
			mustSend(t, stream, heartbeatMessage(session, sequence+2))
		}
		synctest.Wait()
		if state := server.state(t); state != tesserav1.SessionState_SESSION_STATE_CONNECTED {
			t.Fatalf("heartbeating worker is %v", state)
		}
		silent := time.Now()
		expectEnd(t, stream, codes.Aborted)
		if elapsed := time.Since(silent); elapsed <= testLease || elapsed > testLease+time.Second {
			t.Fatalf("silence was detected after %v", elapsed)
		}
		if state := server.state(t); state != tesserav1.SessionState_SESSION_STATE_EXPIRED {
			t.Fatalf("silent worker is %v", state)
		}
	})
}

func TestReplacedSessionIsClosed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := serve(t)
		defer server.stop()
		old, current := server.open(t), server.open(t)
		join(t, old, "run", 1)
		session := join(t, current, "run", 2)
		expectEnd(t, old, codes.Aborted)
		mustSend(t, current, heartbeatMessage(session, 2))
		response, err := current.Recv()
		if err != nil || response.GetAcknowledged().GetSequence() != 2 {
			t.Fatalf("got %v, %v", response, err)
		}
	})
}

func TestRepeatedMessageIsNotAcknowledged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := serve(t)
		defer server.stop()
		stream := server.open(t)
		session := join(t, stream, "run", 1)
		for _, sequence := range []uint64{2, 2, 1, 3} {
			mustSend(t, stream, heartbeatMessage(session, sequence))
		}
		for _, want := range []uint64{2, 3} {
			response, err := stream.Recv()
			if err != nil || response.GetAcknowledged().GetSequence() != want {
				t.Fatalf("got %v, %v, want acknowledgement %d", response, err, want)
			}
		}
	})
}

func TestProtocolViolationsEndTheStream(t *testing.T) {
	oldVersion := registerMessage("run", 1)
	oldVersion.GetRegister().ProtocolVersion = 99
	badIdentity := registerMessage("run", 1)
	badIdentity.GetRegister().WorkerId = "mac\x1b[2J"
	oversized := registerMessage("run", 1)
	oversized.GetRegister().Hardware.CpuModel = strings.Repeat("x", tesserav1.MaxMessageBytes)
	missingStatus := registerMessage("run", 1)
	missingStatus.GetRegister().Status = nil

	for name, test := range map[string]struct {
		first  *tesserav1.ConnectRequest
		second func(session string) *tesserav1.ConnectRequest
		want   codes.Code
	}{
		"unsupported version":   {oldVersion, nil, codes.FailedPrecondition},
		"invalid identity":      {badIdentity, nil, codes.InvalidArgument},
		"oversized message":     {oversized, nil, codes.ResourceExhausted},
		"missing status":        {missingStatus, nil, codes.InvalidArgument},
		"heartbeat before join": {heartbeatMessage("", 1), nil, codes.InvalidArgument},
		"another session":       {registerMessage("run", 1), func(string) *tesserav1.ConnectRequest { return heartbeatMessage("other", 2) }, codes.Aborted},
		"second registration": {registerMessage("run", 1), func(session string) *tesserav1.ConnectRequest {
			r := registerMessage("run", 2)
			r.Sequence, r.SessionId = 2, session
			return r
		}, codes.InvalidArgument},
		"empty message": {registerMessage("run", 1), func(session string) *tesserav1.ConnectRequest {
			return &tesserav1.ConnectRequest{Sequence: 2, SessionId: session}
		}, codes.InvalidArgument},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				server := serve(t)
				defer server.stop()
				stream := server.open(t)
				mustSend(t, stream, test.first)
				if test.second != nil {
					response, err := stream.Recv()
					if err != nil {
						t.Fatal(err)
					}
					mustSend(t, stream, test.second(response.SessionId))
				}
				expectEnd(t, stream, test.want)
			})
		})
	}
}

func TestUnregisteredStreamTimesOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := serve(t)
		defer server.stop()
		expectEnd(t, server.open(t), codes.DeadlineExceeded)
	})
}

func TestWorkerThatStopsReadingIsDropped(t *testing.T) {
	for name, settle := range map[string]func(){
		"burst":  func() {},
		"steady": synctest.Wait,
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				server := serve(t)
				defer server.stop()
				ctx, cancel := context.WithCancel(t.Context())
				stream, err := tesserav1.NewWorkerServiceClient(server.connection).Connect(ctx)
				if err != nil {
					t.Fatal(err)
				}
				session := join(t, stream, "run", 1)
				finished := make(chan struct{})
				go func() {
					defer close(finished)
					for sequence := uint64(2); stream.Send(heartbeatMessage(session, sequence)) == nil; sequence++ {
						settle()
					}
				}()
				defer func() { <-finished }()
				defer cancel()

				time.Sleep(time.Second)
				if state := server.state(t); state != tesserav1.SessionState_SESSION_STATE_DISCONNECTED {
					t.Fatalf("a worker that never reads is %v", state)
				}
				released := make(chan struct{})
				go func() {
					server.coordinator.streams.Wait()
					close(released)
				}()
				synctest.Wait()
				select {
				case <-released:
				default:
					t.Fatal("the coordinator still holds goroutines for the dropped worker")
				}
			})
		})
	}
}

func TestShutdownEndsSessions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := serve(t)
		stream := server.open(t)
		join(t, stream, "run", 1)
		server.coordinator.close(errShuttingDown)
		expectEnd(t, stream, codes.Unavailable)
		server.stop()
	})
}

func TestIgnoredOffersDoNotUseUpARequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := serve(t)
		defer s.stop()
		stream := s.open(t)
		register := registerMessage("run", 1)
		register.GetRegister().Status = serving(4, "d")
		mustSend(t, stream, register)
		registered, err := stream.Recv()
		if err != nil {
			t.Fatal(err)
		}
		offers := make(chan string, 10)
		go func() {
			for {
				response, err := stream.Recv()
				if err != nil {
					return
				}
				if offer := response.GetOffer(); offer != nil {
					offers <- offer.AttemptId
				}
			}
		}()
		ctx, cancel := context.WithCancel(t.Context())
		ended := make(chan error, 2)
		ask := func() {
			_, err := s.coordinator.Generate(ctx, Request{Model: "d", MaxTokens: 5}, func(string, int, *tesserav1.Output) error { return nil })
			ended <- err
		}
		beat := func(sequence uint64) {
			message := heartbeatMessage(registered.SessionId, sequence)
			message.GetHeartbeat().Status = serving(4, "d")
			mustSend(t, stream, message)
			synctest.Wait()
		}
		go ask()
		synctest.Wait()
		if len(offers) != 1 {
			t.Fatalf("got %d offers", len(offers))
		}
		<-offers
		time.Sleep(2 * time.Second)
		beat(2)
		time.Sleep(2 * time.Second)
		beat(3)
		time.Sleep(1100 * time.Millisecond)
		go ask()
		synctest.Wait()
		if len(offers) != 0 {
			t.Fatal("a worker that ignored an offer got more before it reported again")
		}
		if list := s.coordinator.members.list(time.Now()); list[0].Available {
			t.Fatal("a worker that ignored an offer is listed as available")
		}
		select {
		case err := <-ended:
			t.Fatalf("a request ended because its offers were ignored: %v", err)
		default:
		}
		beat(4)
		if len(offers) != 2 {
			t.Fatalf("%d requests were offered after the worker reported again", len(offers))
		}
		for round := range uint64(3) {
			<-offers
			<-offers
			time.Sleep(2 * time.Second)
			beat(5 + 4*round)
			time.Sleep(2 * time.Second)
			beat(6 + 4*round)
			time.Sleep(1100 * time.Millisecond)
			beat(7 + 4*round)
			if len(offers) != 2 || len(ended) != 0 {
				t.Fatalf("round %d left %d offers and %d ended requests", round, len(offers), len(ended))
			}
		}
		cancel()
		for range 2 {
			if err := <-ended; !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
		}
	})
}

func TestOverdueWorkerIsSkippedBeforeItsLeaseEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := serve(t)
		defer s.stop()
		stream := s.open(t)
		register := registerMessage("run", 1)
		register.GetRegister().Status = serving(4, "d")
		mustSend(t, stream, register)
		if _, err := stream.Recv(); err != nil {
			t.Fatal(err)
		}
		time.Sleep(3*time.Second + time.Millisecond)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		answer, err := s.coordinator.Generate(ctx, Request{Model: "d", MaxTokens: 5}, nil)
		if !errors.Is(err, context.DeadlineExceeded) || answer.Worker != "" || answer.Queued < time.Second {
			t.Fatalf("an overdue worker was used: %+v, %v", answer, err)
		}
		if state := s.state(t); state != tesserav1.SessionState_SESSION_STATE_CONNECTED {
			t.Fatalf("the worker is %s", state)
		}
	})
}

func TestOldOfferDoesNotMarkANewSession(t *testing.T) {
	s := serve(t)
	defer s.stop()
	m := s.coordinator.members
	now := time.Now()
	r := request("mac", "run", 1)
	r.status = serving(4, "d")
	mustRegister(t, m, now, r, "old")
	old := offer(m, now, "d", nil)
	r.attempt = 2
	mustRegister(t, m, now, r, "new")
	s.coordinator.expireOffer(old)
	if offer(m, now, "d", nil) == nil {
		t.Fatal("an offer to the old session blocked the new one")
	}
}
