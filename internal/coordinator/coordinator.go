package coordinator

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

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
	MaxHeadStart        time.Duration
	MaxHold             time.Duration
	KeptTurns           int
	RereadTokens        int
	Approvals           func() (Approvals, error)
}

type Coordinator struct {
	tesserav1.UnimplementedWorkerServiceServer
	tesserav1.UnimplementedClusterServiceServer

	config  Config
	logger  *slog.Logger
	mu      sync.Mutex
	members *membership
	waiting []*waiter
	turns   *turns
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
	if config.MaxHold < 0 {
		return nil, errors.New("the time a slot is held for a conversation must not be negative")
	}
	if config.MaxHeadStart < 0 {
		return nil, errors.New("the head start of running conversations must not be negative")
	}
	if config.KeptTurns < 0 || config.KeptTurns > MostKeptTurns || config.KeptTurns > 0 && config.RereadTokens < 1 {
		return nil, fmt.Errorf("kept turns must be 0 to %d and the smallest reread to explain must be positive", MostKeptTurns)
	}
	if config.Policy != scheduler.FastestFinish && config.Policy != scheduler.LeastBusy {
		return nil, fmt.Errorf("policy must be %s or %s", scheduler.FastestFinish, scheduler.LeastBusy)
	}
	members := newMembership(config.LeaseTimeout, config.Retention, config.MaxWorkers, config.LearningWindow)
	members.maxHold = config.MaxHold
	members.quietAfter = config.HeartbeatInterval * 3 / 2
	if config.Approvals != nil {
		approvals, err := config.Approvals()
		if err != nil {
			return nil, err
		}
		members.approvals = approvals
	}
	closing, cancel := context.WithCancelCause(context.Background())
	return &Coordinator{
		config:  config,
		logger:  logger,
		members: members,
		turns:   newTurns(config.KeptTurns),
		closing: closing,
		close:   cancel,
	}, nil
}

func (c *Coordinator) refreshApprovals() {
	if c.config.Approvals == nil {
		return
	}
	approvals, err := c.config.Approvals()
	if err != nil {
		c.logger.Warn("kept the previous approved models", "error", err)
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if approvals.equal(c.members.approvals) {
		return
	}
	c.members.approvals = approvals
	c.logger.Info("approved models changed", "enforced", approvals.Enforced, "approved", len(approvals.Names))
	for worker := range c.members.members {
		c.warnUnapproved(worker)
	}
	c.assign()
}

func (c *Coordinator) warnUnapproved(worker workerID) {
	current := c.members.members[worker]
	if current == nil {
		return
	}
	refused := c.members.unapproved(current)
	if slices.Equal(refused, current.warned) {
		return
	}
	current.warned = refused
	if len(refused) > 0 {
		c.logger.Warn("worker serves models that are not approved and receives no requests for them", "worker", worker, "models", refused)
	}
}

func (c *Coordinator) Serve(ctx context.Context, listener net.Listener, options ...grpc.ServerOption) error {
	server := grpc.NewServer(append([]grpc.ServerOption{
		grpc.MaxRecvMsgSize(tesserav1.MaxAnswerBytes + tesserav1.MaxMessageBytes),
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

func (c *Coordinator) Load() (slots, wanted int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	for _, current := range c.members.members {
		if current.ready() && c.members.responsive(now, current) {
			slots += int(current.status.GetTotalSlots())
			wanted += len(current.attempts)
		}
	}
	return slots, wanted + len(c.waiting)
}

func (c *Coordinator) ListTurns(context.Context, *tesserav1.ListTurnsRequest) (*tesserav1.ListTurnsResponse, error) {
	return &tesserav1.ListTurnsResponse{Enabled: c.config.KeptTurns > 0, Turns: c.turns.list(time.Now())}, nil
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
	c.mu.Lock()
	c.warnUnapproved(request.worker)
	c.mu.Unlock()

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
		if err := c.members.heartbeat(now, worker, session, request.Sequence, message.Heartbeat); err != nil {
			return err
		}
		c.warnUnapproved(worker)
		return nil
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
	var approvalsRead time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if time.Since(approvalsRead) >= c.config.HeartbeatInterval {
				c.refreshApprovals()
				approvalsRead = time.Now()
			}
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
		if err == nil && proto.Size(request) > tesserav1.MaxMessageBytes {
			err = status.Errorf(codes.ResourceExhausted, "a worker message can hold at most %d bytes", tesserav1.MaxMessageBytes)
		}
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
