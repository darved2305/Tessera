package coordinator

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
	"github.com/darved2305/Tessera/internal/access"
	"github.com/darved2305/Tessera/internal/scheduler"
)

const (
	streamsPerPeer = maxSlots + 16
	outboxMessages = 8
)

var (
	errShuttingDown        = errors.New("coordinator is shutting down")
	errSlowWorker          = errors.New("worker stopped reading acknowledgements")
	errRegistrationTimeout = errors.New("worker did not register in time")
	errLeft                = errors.New("worker left")
	errConnectionLost      = errors.New("connection to the worker was lost")
	errRevoked             = errors.New("the worker token was revoked")
)

type Config struct {
	HeartbeatInterval   time.Duration
	LeaseTimeout        time.Duration
	Retention           time.Duration
	RegistrationTimeout time.Duration
	ShutdownTimeout     time.Duration
	MaxWorkers          int
	MaxQueue            int
	MaxAttempts         int
	QueueTimeout        time.Duration
	OfferTimeout        time.Duration
	Policy              scheduler.Policy
	LearningWindow      int
}

type Coordinator struct {
	tesserav1.UnimplementedWorkerServiceServer
	tesserav1.UnimplementedClusterServiceServer

	config  Config
	logger  *slog.Logger
	mu      sync.Mutex
	members *membership
	waiting []*waiter
	closing context.Context
	close   context.CancelCauseFunc
	streams sync.WaitGroup
}

func New(config Config, logger *slog.Logger) (*Coordinator, error) {
	if config.HeartbeatInterval < time.Millisecond {
		return nil, errors.New("heartbeat interval must be at least one millisecond")
	}
	if config.LeaseTimeout < 2*config.HeartbeatInterval {
		return nil, errors.New("lease timeout must be at least twice the heartbeat interval")
	}
	if config.Retention < config.LeaseTimeout || config.MaxWorkers < 1 {
		return nil, errors.New("retention must cover the lease timeout and at least one worker must be allowed")
	}
	if config.RegistrationTimeout <= 0 || config.ShutdownTimeout <= 0 {
		return nil, errors.New("registration and shutdown timeouts must be positive")
	}
	if config.LearningWindow < 1 || config.MaxQueue < 1 || config.MaxAttempts < 1 || config.QueueTimeout <= 0 || config.OfferTimeout <= 0 {
		return nil, errors.New("queue, attempt, offer and learning limits must be positive")
	}
	if config.Policy != scheduler.FastestFinish && config.Policy != scheduler.LeastBusy {
		return nil, fmt.Errorf("policy must be %s or %s", scheduler.FastestFinish, scheduler.LeastBusy)
	}
	closing, cancel := context.WithCancelCause(context.Background())
	return &Coordinator{
		config:  config,
		logger:  logger,
		members: newMembership(config.LeaseTimeout, config.Retention, config.MaxWorkers, config.LearningWindow),
		closing: closing,
		close:   cancel,
	}, nil
}

func (c *Coordinator) Serve(ctx context.Context, listener net.Listener, options ...grpc.ServerOption) error {
	server := grpc.NewServer(append([]grpc.ServerOption{
		grpc.MaxRecvMsgSize(tesserav1.MaxMessageBytes),
		grpc.MaxConcurrentStreams(streamsPerPeer),
		grpc.ConnectionTimeout(c.config.RegistrationTimeout),
		grpc.KeepaliveParams(keepalive.ServerParameters{Time: 30 * time.Second, Timeout: 10 * time.Second}),
		grpc.WaitForHandlers(true),
	}, options...)...)
	healthServer := health.NewServer()
	grpc_health_v1.RegisterHealthServer(server, healthServer)
	tesserav1.RegisterWorkerServiceServer(server, c)
	tesserav1.RegisterClusterServiceServer(server, c)

	var background sync.WaitGroup
	sweepCtx, stopSweeping := context.WithCancel(ctx)
	background.Go(func() { c.expireSessions(sweepCtx) })
	background.Go(func() {
		<-sweepCtx.Done()
		healthServer.Shutdown()
		c.close(errShuttingDown)
		deadline := time.AfterFunc(c.config.ShutdownTimeout, server.Stop)
		defer deadline.Stop()
		server.GracefulStop()
	})
	err := server.Serve(listener)
	stopSweeping()
	background.Wait()
	c.streams.Wait()
	if err != nil {
		return fmt.Errorf("serve coordinator: %w", err)
	}
	return nil
}

func (c *Coordinator) ListWorkers(context.Context, *tesserav1.ListWorkersRequest) (*tesserav1.ListWorkersResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return &tesserav1.ListWorkersResponse{Workers: c.members.list(time.Now())}, nil
}

func (c *Coordinator) Connect(stream grpc.BidiStreamingServer[tesserav1.ConnectRequest, tesserav1.ConnectResponse]) error {
	ctx, end := context.WithCancelCause(stream.Context())
	defer end(nil)
	stopWatching := context.AfterFunc(c.closing, func() { end(context.Cause(c.closing)) })
	defer stopWatching()

	received := make(chan *tesserav1.ConnectRequest)
	c.streams.Go(func() { receive(ctx, end, stream, received) })

	first, err := awaitRegistration(ctx, received, c.config.RegistrationTimeout)
	if err != nil {
		return closingStatus(err)
	}
	request, err := parseRegistration(first)
	if err != nil {
		return err
	}
	if allowed, bound := access.WorkerID(ctx); bound && allowed != string(request.worker) {
		return status.Errorf(codes.PermissionDenied, "this token belongs to worker %s", allowed)
	}
	session := sessionID(rand.Text())
	logger := c.logger.With("worker", request.worker, "session", session)
	offers := make(chan attemptID, maxSlots)
	if err := c.register(request, session, first.Sequence, offers, end); err != nil {
		logger.Warn("worker rejected", "reason", err)
		return closingStatus(err)
	}
	logger.Info("worker registered", "simulated", request.simulated, "attempt", request.attempt)

	outbox := make(chan *tesserav1.ConnectResponse, outboxMessages)
	c.streams.Go(func() { send(ctx, end, stream, session, outbox, offers) })
	outbox <- &tesserav1.ConnectResponse{
		SessionId: string(session),
		Message: &tesserav1.ConnectResponse_Registered{Registered: &tesserav1.Registered{
			HeartbeatIntervalMs: uint64(c.config.HeartbeatInterval.Milliseconds()),
			LeaseTimeoutMs:      uint64(c.config.LeaseTimeout.Milliseconds()),
		}},
	}

	err = c.follow(ctx, request.worker, session, received, outbox, logger)
	if errors.Is(err, errLeft) {
		logger.Info("worker left")
		return nil
	}
	if stream.Context().Err() != nil || errors.Is(err, io.EOF) {
		err = errConnectionLost
	}
	c.mu.Lock()
	c.members.disconnect(request.worker, session)
	c.mu.Unlock()
	logger.Warn("worker session ended", "reason", err)
	return closingStatus(err)
}

func (c *Coordinator) register(request registration, session sessionID, sequence uint64, offers chan attemptID, fence context.CancelCauseFunc) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.assign()
	return c.members.register(time.Now(), request, session, sequence, offers, fence)
}

func (c *Coordinator) follow(ctx context.Context, worker workerID, session sessionID, received <-chan *tesserav1.ConnectRequest, outbox chan<- *tesserav1.ConnectResponse, logger *slog.Logger) error {
	for {
		var request *tesserav1.ConnectRequest
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case request = <-received:
		}
		if !access.StillValid(ctx) {
			return errRevoked
		}
		err := c.apply(worker, session, request)
		if errors.Is(err, errStaleSequence) {
			logger.Debug("ignored repeated message", "sequence", request.Sequence)
			continue
		}
		if err != nil {
			return err
		}
		select {
		case outbox <- &tesserav1.ConnectResponse{
			SessionId: string(session),
			Message:   &tesserav1.ConnectResponse_Acknowledged{Acknowledged: &tesserav1.Acknowledged{Sequence: request.Sequence}},
		}:
		default:
			return errSlowWorker
		}
	}
}

func (c *Coordinator) apply(worker workerID, session sessionID, request *tesserav1.ConnectRequest) error {
	if sessionID(request.SessionId) != session {
		return errSessionNotActive
	}
	if heartbeat := request.GetHeartbeat(); heartbeat != nil {
		if err := validateStatus(heartbeat.Status); err != nil {
			return err
		}
		if len(heartbeat.RememberedConversations) > tesserav1.MaxRemembered {
			return status.Errorf(codes.InvalidArgument, "a worker can report at most %d conversations", tesserav1.MaxRemembered)
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.assign()
	now := time.Now()
	switch message := request.Message.(type) {
	case *tesserav1.ConnectRequest_Heartbeat:
		return c.members.heartbeat(now, worker, session, request.Sequence, message.Heartbeat)
	case *tesserav1.ConnectRequest_Drain:
		return c.members.drain(now, worker, session, request.Sequence)
	case *tesserav1.ConnectRequest_Leave:
		if err := c.members.leave(now, worker, session, request.Sequence); err != nil {
			return err
		}
		return errLeft
	default:
		return status.Error(codes.InvalidArgument, "message is not valid after registration")
	}
}

func (c *Coordinator) expireSessions(ctx context.Context) {
	ticker := time.NewTicker(max(c.config.HeartbeatInterval/4, time.Millisecond))
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.mu.Lock()
			expired := c.members.expire(time.Now())
			c.mu.Unlock()
			for _, worker := range expired {
				c.logger.Warn("worker lease expired", "worker", worker)
			}
		}
	}
}

func receive(ctx context.Context, end context.CancelCauseFunc, stream grpc.BidiStreamingServer[tesserav1.ConnectRequest, tesserav1.ConnectResponse], received chan<- *tesserav1.ConnectRequest) {
	for {
		request, err := stream.Recv()
		if err != nil {
			end(err)
			return
		}
		select {
		case received <- request:
		case <-ctx.Done():
			return
		}
	}
}

func send(ctx context.Context, end context.CancelCauseFunc, stream grpc.BidiStreamingServer[tesserav1.ConnectRequest, tesserav1.ConnectResponse], session sessionID, outbox <-chan *tesserav1.ConnectResponse, offers <-chan attemptID) {
	response := <-outbox
	for {
		if err := stream.Send(response); err != nil {
			end(err)
			return
		}
		select {
		case <-ctx.Done():
			return
		case response = <-outbox:
		case id := <-offers:
			response = &tesserav1.ConnectResponse{
				SessionId: string(session),
				Message:   &tesserav1.ConnectResponse_Offer{Offer: &tesserav1.Offer{AttemptId: string(id)}},
			}
		}
	}
}

func awaitRegistration(ctx context.Context, received <-chan *tesserav1.ConnectRequest, timeout time.Duration) (*tesserav1.ConnectRequest, error) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case request := <-received:
		return request, nil
	case <-timer.C:
		return nil, errRegistrationTimeout
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	}
}

func closingStatus(err error) error {
	code := codes.Unavailable
	switch {
	case errors.Is(err, io.EOF):
		return nil
	case errors.Is(err, errRevoked):
		code = codes.PermissionDenied
	case errors.Is(err, errDuplicateWorker):
		code = codes.AlreadyExists
	case errors.Is(err, errStaleConnection), errors.Is(err, errSessionReplaced),
		errors.Is(err, errSessionExpired), errors.Is(err, errSessionNotActive):
		code = codes.Aborted
	case errors.Is(err, errClusterFull), errors.Is(err, errSlowWorker):
		code = codes.ResourceExhausted
	case errors.Is(err, errRegistrationTimeout):
		code = codes.DeadlineExceeded
	case errors.Is(err, errShuttingDown):
	default:
		return status.Convert(err).Err()
	}
	return status.Error(code, err.Error())
}
