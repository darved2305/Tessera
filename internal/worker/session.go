package worker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
)

var (
	errRegistrationTimeout = errors.New("coordinator did not answer the registration in time")
	errCoordinatorSilent   = errors.New("coordinator stopped acknowledging heartbeats")
	errProtocol            = errors.New("coordinator sent an unexpected message")
)

type link struct {
	address     string
	dialOptions []grpc.DialOption
	register    *tesserav1.Register
	board       *statusBoard
	work        *executor
	release     func()
	timing      Timing
	logger      *slog.Logger
	end         *endTime
}

// status is what the worker reports now, with the time left before its end.
func (l *link) status() *tesserav1.WorkerStatus {
	refreshMemory(l.board)
	return l.end.report(l.board.snapshot())
}

func (l *link) maintain(ctx context.Context) error {
	var duplicateSince time.Time
	failures := 0
	for attempt := uint64(1); ; attempt++ {
		if l.end.reached() {
			return nil
		}
		started := time.Now()
		err := l.connect(ctx, attempt)
		if ctx.Err() != nil {
			if err != nil && !errors.Is(err, context.Canceled) {
				l.logger.Warn("left without confirmation from the coordinator", "error", err)
			}
			return nil
		}
		if permanent(err) {
			return fmt.Errorf("join coordinator %s: %w", l.address, err)
		}
		if status.Code(err) != codes.AlreadyExists {
			duplicateSince = time.Time{}
		} else if duplicateSince.IsZero() {
			duplicateSince = time.Now()
		} else if time.Since(duplicateSince) > l.timing.DuplicateTimeout {
			return fmt.Errorf("join coordinator %s: %w", l.address, err)
		}
		if time.Since(started) > l.timing.Retry.Max {
			failures = 0
		}
		failures++
		delay := l.timing.Retry.delay(failures)
		l.logger.Warn("connection lost", "error", err, "retry_in", delay.Round(time.Millisecond))
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(delay):
		}
	}
}

func permanent(err error) bool {
	switch status.Code(err) {
	case codes.InvalidArgument, codes.FailedPrecondition, codes.Unimplemented,
		codes.Unauthenticated, codes.PermissionDenied:
		return true
	default:
		return false
	}
}

func (l *link) connect(ctx context.Context, attempt uint64) error {
	streamCtx, end := context.WithCancelCause(context.WithoutCancel(ctx))
	defer end(nil)
	options := append([]grpc.DialOption{
		grpc.WithDisableRetry(),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(tesserav1.MaxMessageBytes)),
	}, l.dialOptions...)
	connection, err := grpc.NewClient(l.address, options...)
	if err != nil {
		return err
	}
	defer connection.Close()

	stopAbandoning := context.AfterFunc(ctx, func() { end(ctx.Err()) })
	defer stopAbandoning()
	watchdog := time.AfterFunc(l.timing.RegistrationTimeout, func() { end(errRegistrationTimeout) })
	defer watchdog.Stop()

	client := tesserav1.NewWorkerServiceClient(connection)
	s, err := l.join(streamCtx, client, attempt)
	if err != nil {
		if cause := context.Cause(streamCtx); cause != nil {
			return cause
		}
		return err
	}
	if !stopAbandoning() || !watchdog.Stop() {
		<-streamCtx.Done()
		return context.Cause(streamCtx)
	}
	l.logger.Info("joined cluster", "session", s.id, "heartbeat", s.heartbeatInterval, "lease", s.leaseTimeout)
	defer l.work.running.Wait()
	defer end(nil)
	return l.follow(ctx, streamCtx, end, s)
}

func (l *link) join(ctx context.Context, client tesserav1.WorkerServiceClient, attempt uint64) (*session, error) {
	stream, err := client.Connect(ctx)
	if err != nil {
		return nil, err
	}
	s := &session{stream: stream, client: client, work: l.work}
	register := proto.CloneOf(l.register)
	register.ConnectionAttempt = attempt
	register.Status = l.status()
	err = s.send(&tesserav1.ConnectRequest{Message: &tesserav1.ConnectRequest_Register{Register: register}})
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	response, err := stream.Recv()
	if err != nil {
		return nil, err
	}
	accepted := response.GetRegistered()
	if accepted == nil || accepted.HeartbeatIntervalMs == 0 || accepted.LeaseTimeoutMs <= accepted.HeartbeatIntervalMs {
		return nil, errProtocol
	}
	s.id = response.SessionId
	s.heartbeatInterval = time.Duration(accepted.HeartbeatIntervalMs) * time.Millisecond
	s.leaseTimeout = time.Duration(accepted.LeaseTimeoutMs) * time.Millisecond
	return s, nil
}

func (l *link) follow(ctx, streamCtx context.Context, end context.CancelCauseFunc, s *session) error {
	watchdog := time.AfterFunc(s.leaseTimeout, func() { end(errCoordinatorSilent) })
	defer watchdog.Stop()
	acknowledged := make(chan uint64)
	var reader sync.WaitGroup
	defer reader.Wait()
	defer end(nil)
	reader.Go(func() { end(s.receive(streamCtx, acknowledged)) })

	ticker := time.NewTicker(s.heartbeatInterval)
	defer ticker.Stop()
	shutdown := ctx.Done()
	released := make(chan struct{})
	var drainSequence uint64
	leaving := false

	for {
		var err error
		select {
		case <-streamCtx.Done():
			if cause := context.Cause(streamCtx); !leaving || !errors.Is(cause, io.EOF) {
				return cause
			}
			return nil
		case sequence := <-acknowledged:
			watchdog.Reset(s.leaseTimeout)
			if drainSequence != 0 && sequence == drainSequence {
				go func() {
					l.release()
					close(released)
				}()
			}
		case <-shutdown:
			shutdown = nil
			l.logger.Info("draining")
			l.work.drain()
			err = s.send(&tesserav1.ConnectRequest{Message: &tesserav1.ConnectRequest_Drain{Drain: &tesserav1.Drain{}}})
			drainSequence = s.sequence
		case <-released:
			released = nil
			leaving = true
			ticker.Stop()
			err = s.send(&tesserav1.ConnectRequest{Message: &tesserav1.ConnectRequest_Leave{Leave: &tesserav1.Leave{}}})
			if err == nil {
				err = s.stream.CloseSend()
			}
		case <-l.board.changed:
			if !leaving {
				err = s.heartbeat(l.status())
			}
		case <-ticker.C:
			l.end.reached()
			err = s.heartbeat(l.status())
		}
		if errors.Is(err, io.EOF) {
			<-streamCtx.Done()
			continue
		}
		if err != nil {
			end(err)
		}
	}
}

type session struct {
	client            tesserav1.WorkerServiceClient
	work              *executor
	stream            grpc.BidiStreamingClient[tesserav1.ConnectRequest, tesserav1.ConnectResponse]
	id                string
	sequence          uint64
	heartbeatInterval time.Duration
	leaseTimeout      time.Duration
}

func (s *session) send(request *tesserav1.ConnectRequest) error {
	s.sequence++
	request.Sequence = s.sequence
	request.SessionId = s.id
	return s.stream.Send(request)
}

func (s *session) heartbeat(status *tesserav1.WorkerStatus) error {
	return s.send(&tesserav1.ConnectRequest{
		Message: &tesserav1.ConnectRequest_Heartbeat{Heartbeat: &tesserav1.Heartbeat{Status: status, ActiveAttempts: s.work.activeAttempts(), RememberedConversations: s.work.remembered()}},
	})
}

func (s *session) receive(ctx context.Context, acknowledged chan<- uint64) error {
	for {
		response, err := s.stream.Recv()
		if err != nil {
			return err
		}
		if response.SessionId != s.id {
			return errProtocol
		}
		if offer := response.GetOffer(); offer != nil {
			s.work.start(ctx, s.client, s.id, offer.AttemptId)
			continue
		}
		message := response.GetAcknowledged()
		if message == nil {
			return errProtocol
		}
		select {
		case acknowledged <- message.Sequence:
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	}
}
