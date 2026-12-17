package worker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
	"github.com/darved2305/Tessera/internal/engine"
	"github.com/darved2305/Tessera/internal/memory"
	"github.com/darved2305/Tessera/internal/prefix"
	"github.com/darved2305/Tessera/internal/scheduler"
)

var errReturned = errors.New("the owner took the computer back")

type chatRunner interface {
	Chat(ctx context.Context, request engine.ChatRequest, emit func(string) error) (engine.Result, error)
}

type rememberer interface {
	Keys() []prefix.Key
}

type finder interface {
	Find(key prefix.Key) memory.Place
	Age() time.Duration
}

type executor struct {
	mu       sync.Mutex
	runner   chatRunner
	model    string
	slots    int
	profile  *scheduler.Profile
	window   int
	draining bool
	paused   bool
	active   map[string]*activeAttempt
	pending  int
	idle     chan struct{}
	running  sync.WaitGroup
	board    *statusBoard
	logger   *slog.Logger
}

type activeAttempt struct {
	stop    context.CancelCauseFunc
	visible bool
}

func newExecutor(board *statusBoard, logger *slog.Logger) *executor {
	return &executor{active: make(map[string]*activeAttempt), board: board, logger: logger}
}

func (e *executor) use(runner chatRunner, modelSHA256 string, slots int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.runner, e.model, e.slots = runner, modelSHA256, slots
}

func (e *executor) trust(speeds []*tesserav1.Speed, window int) {
	var known []scheduler.Speed
	for _, speed := range speeds {
		known = append(known, scheduler.Speed{
			Concurrency:         int(speed.Concurrency),
			PromptPerSecond:     speed.PromptTokensPerSecond,
			GenerationPerSecond: speed.GenerationTokensPerSecond,
		})
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.profile, e.window = scheduler.NewProfile(known), window
}

func (e *executor) learn(startedWith int, timings engine.Timings) {
	e.mu.Lock()
	if e.profile == nil {
		e.mu.Unlock()
		return
	}
	concurrency := (startedWith + len(e.active) + 1) / 2
	e.profile.Observe(concurrency, timings.ProcessedPromptTokens, milliseconds(timings.PromptMS),
		timings.GeneratedTokens, milliseconds(timings.GenerationMS), e.window)
	speeds := e.speeds()
	e.mu.Unlock()
	e.board.update(func(status *tesserav1.WorkerStatus) { status.Speeds = speeds })
}

func (e *executor) speeds() []*tesserav1.Speed {
	var speeds []*tesserav1.Speed
	for _, speed := range e.profile.Measured() {
		speeds = append(speeds, &tesserav1.Speed{
			Concurrency:               uint32(speed.Concurrency),
			PromptTokensPerSecond:     speed.PromptPerSecond,
			GenerationTokensPerSecond: speed.GenerationPerSecond,
		})
	}
	return speeds
}

func (e *executor) withdraw() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.runner, e.model, e.slots = nil, "", 0
}

func (e *executor) activeAttempts() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Sorted(maps.Keys(e.active))
}

func (e *executor) remembered() [][]byte {
	e.mu.Lock()
	known, ok := e.runner.(rememberer)
	e.mu.Unlock()
	if !ok {
		return nil
	}
	keys := known.Keys()
	encoded := make([][]byte, 0, min(len(keys), tesserav1.MaxRemembered))
	for _, key := range keys[:min(len(keys), tesserav1.MaxRemembered)] {
		encoded = append(encoded, key[:])
	}
	return encoded
}

func (e *executor) drain() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.draining = true
}

func (e *executor) pause() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.paused = true
	for _, current := range e.active {
		if !current.visible {
			current.stop(errReturned)
		}
	}
}

func (e *executor) stopAll() {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, current := range e.active {
		current.stop(errReturned)
	}
}

func (e *executor) resume() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.paused = false
}

func (e *executor) show(attempt string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	current := e.active[attempt]
	if current == nil || e.paused && !current.visible {
		return false
	}
	current.visible = true
	return true
}

func (e *executor) waitIdle(timeout time.Duration) bool {
	e.mu.Lock()
	if e.pending == 0 {
		e.mu.Unlock()
		return true
	}
	if e.idle == nil {
		e.idle = make(chan struct{})
	}
	idle := e.idle
	e.mu.Unlock()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-idle:
		return true
	case <-timer.C:
		return false
	}
}

func (e *executor) begin(attempt string, stop context.CancelCauseFunc) (chatRunner, string, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if _, repeated := e.active[attempt]; repeated || e.draining || e.paused || e.runner == nil || len(e.active) >= e.slots {
		return nil, "", false
	}
	e.active[attempt] = &activeAttempt{stop: stop}
	return e.runner, e.model, true
}

func (e *executor) end(attempt string) {
	e.mu.Lock()
	delete(e.active, attempt)
	e.mu.Unlock()
	e.board.notify()
}

func (e *executor) addPending(change int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.pending += change
	if e.pending == 0 && e.idle != nil {
		close(e.idle)
		e.idle = nil
	}
}

func (e *executor) start(ctx context.Context, client tesserav1.WorkerServiceClient, session, attempt string) {
	e.addPending(1)
	e.running.Go(func() {
		defer e.addPending(-1)
		if err := e.run(ctx, client, session, attempt); err != nil && ctx.Err() == nil {
			e.logger.Warn("attempt ended early", "attempt", attempt, "error", err)
		}
	})
}

func (e *executor) run(ctx context.Context, client tesserav1.WorkerServiceClient, session, attempt string) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	working, stopWorking := context.WithCancelCause(ctx)
	defer stopWorking(nil)
	runner, model, accepted := e.begin(attempt, stopWorking)
	release := sync.OnceFunc(func() {
		if accepted {
			e.end(attempt)
		}
	})
	defer release()

	stream, err := client.Run(ctx, grpc.MaxCallRecvMsgSize(tesserav1.MaxStartBytes))
	if err != nil {
		return err
	}
	if err := stream.Send(&tesserav1.RunRequest{Message: &tesserav1.RunRequest_Claim{
		Claim: &tesserav1.Claim{SessionId: session, AttemptId: attempt},
	}}); err != nil {
		return streamError(stream, err)
	}
	if !accepted {
		return reject(stream, "worker has no free slot")
	}
	response, err := stream.Recv()
	if err != nil {
		return err
	}
	start := response.GetStart()
	if start == nil {
		return errProtocol
	}
	if start.ModelSha256 != model {
		release()
		return reject(stream, "worker no longer serves this model")
	}
	go func() {
		stream.Recv()
		cancel()
	}()

	if start.DeadlineMs > 0 {
		var stop context.CancelFunc
		working, stop = context.WithTimeout(working, time.Duration(start.DeadlineMs)*time.Millisecond)
		defer stop()
	}
	send := func(output *tesserav1.Output) error {
		if !start.Restartable && !e.show(attempt) {
			return errReturned
		}
		return stream.Send(&tesserav1.RunRequest{Message: &tesserav1.RunRequest_Output{Output: output}})
	}
	request := chatRequest(start)
	request.Reasoning = func(text string) error { return send(&tesserav1.Output{Reasoning: text}) }
	startedWith := len(e.activeAttempts())
	earlierTurn := findEarlier(runner, start.EarlierTurn)
	var result engine.Result
	if start.Api == tesserav1.API_API_UNSPECIFIED {
		result, err = runner.Chat(working, request, func(text string) error { return send(&tesserav1.Output{Text: text}) })
	} else {
		result, err = passThrough(working, runner, start, send)
	}
	if err == nil {
		e.learn(startedWith, result.Timings)
	}
	release()
	finished := describeResult(result, err, context.Cause(working))
	finished.EarlierTurn = earlierTurn
	if known, supported := runner.(finder); supported {
		finished.MemoryAgeMs = uint64(known.Age().Milliseconds())
	}
	if err := finish(stream, finished); err != nil {
		return err
	}
	<-stream.Context().Done()
	return nil
}

func findEarlier(runner chatRunner, key []byte) tesserav1.Place {
	known, supported := runner.(finder)
	if !supported || len(key) != prefix.KeyBytes {
		return tesserav1.Place_PLACE_UNSPECIFIED
	}
	return map[memory.Place]tesserav1.Place{
		memory.InSlot:   tesserav1.Place_PLACE_SLOT,
		memory.OnDisk:   tesserav1.Place_PLACE_DISK,
		memory.InUse:    tesserav1.Place_PLACE_BUSY,
		memory.Branched: tesserav1.Place_PLACE_BRANCHED,
		memory.Gone:     tesserav1.Place_PLACE_GONE,
	}[known.Find(prefix.Key(key))]
}

type forwarder interface {
	Forward(ctx context.Context, request engine.ForwardRequest, emit func(engine.ForwardEvent) error) (engine.Result, error)
}

var enginePaths = map[tesserav1.API]string{
	tesserav1.API_API_CHAT:         engine.ChatPath,
	tesserav1.API_API_MESSAGES:     engine.MessagesPath,
	tesserav1.API_API_COUNT_TOKENS: engine.CountTokensPath,
	tesserav1.API_API_RESPONSES:    engine.ResponsesPath,
}

func passThrough(ctx context.Context, runner chatRunner, start *tesserav1.Start, send func(*tesserav1.Output) error) (engine.Result, error) {
	forward, supported := runner.(forwarder)
	if !supported {
		return engine.Result{}, &engine.StatusError{Status: http.StatusBadRequest, Message: "this worker does not support this kind of request"}
	}
	body, err := prefix.DecodeBody(start.Body)
	if err != nil {
		return engine.Result{}, &engine.StatusError{Status: http.StatusBadRequest, Message: err.Error()}
	}
	path, known := enginePaths[start.Api]
	if !known {
		return engine.Result{}, &engine.StatusError{Status: http.StatusBadRequest, Message: fmt.Sprintf("this worker does not know request kind %d", start.Api)}
	}
	return forward.Forward(ctx, engine.ForwardRequest{Path: path, Body: body, Background: start.Background}, func(event engine.ForwardEvent) error {
		return send(&tesserav1.Output{Event: event.Data, Visible: event.Visible})
	})
}

func milliseconds(value float64) time.Duration {
	return time.Duration(value * float64(time.Millisecond))
}

func chatRequest(start *tesserav1.Start) engine.ChatRequest {
	request := engine.ChatRequest{MaxTokens: int(start.MaxTokens), Temperature: start.Temperature, Background: start.Background}
	for _, message := range start.Messages {
		request.Messages = append(request.Messages, engine.Message{Role: message.Role, Content: message.Content})
	}
	return request
}

func describeResult(result engine.Result, err, stopped error) *tesserav1.Finished {
	if err == nil {
		timings := result.Timings
		finished := &tesserav1.Finished{
			Outcome:            tesserav1.Outcome_OUTCOME_COMPLETED,
			FinishReason:       result.FinishReason,
			PromptTokens:       uint32(timings.CachedPromptTokens + timings.ProcessedPromptTokens),
			CachedPromptTokens: uint32(timings.CachedPromptTokens),
			GeneratedTokens:    uint32(timings.GeneratedTokens),
			PromptMs:           timings.PromptMS,
			GenerationMs:       timings.GenerationMS,
		}
		if result.MatchingTokens != nil {
			matching := uint32(*result.MatchingTokens)
			finished.MatchingPromptTokens = &matching
		}
		return finished
	}
	outcome := tesserav1.Outcome_OUTCOME_FAILED
	if errors.Is(err, errReturned) || errors.Is(stopped, errReturned) {
		outcome, err = tesserav1.Outcome_OUTCOME_REJECTED, errReturned
	} else if refused, ok := errors.AsType[*engine.StatusError](err); ok && refused.Status >= 400 && refused.Status < 500 {
		return &tesserav1.Finished{Outcome: tesserav1.Outcome_OUTCOME_INVALID, Detail: shortDetail(errors.New(refused.Message))}
	} else if errors.Is(err, context.DeadlineExceeded) || errors.Is(stopped, context.DeadlineExceeded) {
		outcome = tesserav1.Outcome_OUTCOME_DEADLINE_EXCEEDED
	}
	return &tesserav1.Finished{Outcome: outcome, Detail: shortDetail(err)}
}

func finish(stream tesserav1.WorkerService_RunClient, result *tesserav1.Finished) error {
	if err := stream.Send(&tesserav1.RunRequest{Message: &tesserav1.RunRequest_Finished{Finished: result}}); err != nil {
		return err
	}
	return stream.CloseSend()
}

func reject(stream tesserav1.WorkerService_RunClient, detail string) error {
	if err := finish(stream, &tesserav1.Finished{Outcome: tesserav1.Outcome_OUTCOME_REJECTED, Detail: detail}); err != nil {
		return err
	}
	if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
		return err
	}
	return nil
}

func streamError(stream tesserav1.WorkerService_RunClient, err error) error {
	if _, received := stream.Recv(); received != nil {
		return received
	}
	return err
}
