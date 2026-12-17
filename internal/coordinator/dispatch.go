package coordinator

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
	"github.com/darved2305/Tessera/internal/access"
	"github.com/darved2305/Tessera/internal/scheduler"
)

const attemptEvents = 32

var (
	ErrNoWorker       = errors.New("no connected worker serves this model")
	ErrAmbiguousModel = errors.New("workers serve different files under this name, use the sha256 digest")
	ErrQueueFull      = errors.New("too many requests are waiting")
	ErrQueueTimeout   = errors.New("no worker became free in time")
	ErrInterrupted    = errors.New("the answer was interrupted after it started")
	ErrInvalidRequest = errors.New("the model rejected the request")
	ErrAttemptFailed  = errors.New("the worker could not finish the request")
	ErrOutputTooLong  = errors.New("the answer is larger than 1 MiB, ask for a stream")
	ErrUnsupportedAPI = errors.New("no connected worker's engine answers this API, update llama.cpp on the workers")

	errRejected      = errors.New("worker declined the request")
	errWorkerLost    = errors.New("worker session ended")
	errOfferExpired  = errors.New("worker did not claim the offer in time")
	errRunLost       = errors.New("worker closed the request stream early")
	errAttemptClosed = errors.New("attempt is not open")
	errCallerDone    = errors.New("caller finished with the attempt")
)

type Request struct {
	Model       string
	Messages    []*tesserav1.ChatMessage
	MaxTokens   uint32
	Temperature float64
	Stream      bool
	API         tesserav1.API
	Body        map[string]any
	EncodedBody []byte
	Background  bool
}

type Answer struct {
	Text      string
	Reasoning string
	Event     []byte
	Worker    string
	Model     string
	Attempts  int
	Finished  *tesserav1.Finished
	Queued    time.Duration
	Predicted time.Duration
}

type Emit func(worker string, attempts int, output *tesserav1.Output) error

type attemptID string

type attempt struct {
	id      attemptID
	worker  workerID
	session sessionID
	claimed bool
	ended   bool
	ctx     context.Context
	end     context.CancelCauseFunc
	start   *tesserav1.Start
	started time.Time
	events  chan *tesserav1.RunRequest

	shape         shape
	work          scheduler.Work
	expectedReuse int
	predicted     time.Duration
	generated     atomic.Int32
}

type waiter struct {
	shape    shape
	failures map[sessionID]time.Time
	patience time.Time
	assigned chan *attempt
	giveUp   time.Time
}

func (c *Coordinator) Generate(ctx context.Context, request Request, emit Emit) (Answer, error) {
	digest, err := c.resolveModel(request.Model)
	if err != nil {
		return Answer{}, err
	}
	c.mu.Lock()
	unsupported := !c.members.answer(digest, request.API)
	c.mu.Unlock()
	if unsupported {
		return Answer{}, ErrUnsupportedAPI
	}
	logger := c.logger.With("request", rand.Text()[:12])
	wanted := shapeOf(digest, request)
	wanted.earlier = c.turns.find(wanted)
	c.mu.Lock()
	c.members.returns.arrive(&wanted, time.Now(), c.config.MaxHeadStart, c.config.LearningWindow)
	c.mu.Unlock()
	answered := false
	defer func() {
		if !answered {
			c.mu.Lock()
			defer c.mu.Unlock()
			c.members.returns.pause(wanted, time.Now(), c.config.LearningWindow)
		}
	}()
	failures := make(map[sessionID]time.Time)
	var previous error
	var queued time.Duration
	for number := 1; ; {
		arrived := time.Now()
		current, err := c.reserve(ctx, wanted, failures)
		if err != nil {
			return Answer{Attempts: number - 1, Queued: queued + time.Since(arrived)}, errors.Join(err, previous)
		}
		started := time.Now()
		queued += started.Sub(arrived)
		answer, err := c.forward(ctx, current, request, func(output *tesserav1.Output) error {
			return emit(string(current.worker), number, output)
		})
		answer.Worker, answer.Model, answer.Attempts = string(current.worker), digest, number
		answer.Queued, answer.Predicted = queued, current.predicted
		details := []any{"worker", current.worker, "attempt", number, "duration", time.Since(started).Round(time.Millisecond),
			"predicted", current.predicted.Round(time.Millisecond), "queued", started.Sub(arrived).Round(time.Millisecond)}
		if err == nil {
			answered = true
			details = append(details, "prompt_tokens", answer.Finished.PromptTokens, "cached_tokens", answer.Finished.CachedPromptTokens, "generated_tokens", answer.Finished.GeneratedTokens)
			logger.Info("request completed", append(details, c.explain(current, answer)...)...)
			return answer, nil
		}
		logger.Warn("attempt failed", append(details, "error", err)...)
		if ctx.Err() != nil || !errors.Is(err, ErrAttemptFailed) {
			return answer, err
		}
		if !errors.Is(err, errRejected) && !errors.Is(err, errOfferExpired) {
			if number == c.config.MaxAttempts {
				return answer, err
			}
			number++
		}
		failures[current.session] = time.Now()
		previous = err
	}
}

type ServedModel struct {
	Name               string
	SHA256             string
	Context            int
	Workers            int
	SavesConversations bool
}

func (c *Coordinator) Models() []ServedModel {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.members.models()
}

func (c *Coordinator) resolveModel(name string) (string, error) {
	digest := ""
	for _, model := range c.Models() {
		if model.SHA256 == name {
			return name, nil
		}
		if model.Name != name {
			continue
		}
		if digest != "" && digest != model.SHA256 {
			return "", ErrAmbiguousModel
		}
		digest = model.SHA256
	}
	if digest == "" {
		c.mu.Lock()
		defer c.mu.Unlock()
		if recent, found := c.members.recentModel(time.Now(), name); found {
			if !c.members.approvals.allows(recent) {
				return "", ErrNotApproved
			}
			return recent, nil
		}
		return "", ErrNoWorker
	}
	return digest, nil
}

func (c *Coordinator) reserve(ctx context.Context, wanted shape, failures map[sessionID]time.Time) (*attempt, error) {
	w := &waiter{shape: wanted, failures: failures, assigned: make(chan *attempt, 1)}
	c.mu.Lock()
	if len(c.waiting) >= c.config.MaxQueue {
		c.mu.Unlock()
		return nil, ErrQueueFull
	}
	place, _ := slices.BinarySearchFunc(c.waiting, w, func(a, b *waiter) int {
		if a.shape.background != b.shape.background {
			if b.shape.background {
				return -1
			}
			return 1
		}
		return cmp.Or(a.shape.turn.Compare(b.shape.turn), -1)
	})
	c.waiting = slices.Insert(c.waiting, place, w)
	c.assign()
	c.mu.Unlock()

	timer := time.NewTimer(c.config.QueueTimeout)
	defer timer.Stop()
	var reason error
	select {
	case current := <-w.assigned:
		return current, nil
	case <-timer.C:
		reason = ErrQueueTimeout
	case <-ctx.Done():
		reason = context.Cause(ctx)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if index := slices.Index(c.waiting, w); index >= 0 {
		c.waiting = slices.Delete(c.waiting, index, index+1)
		return nil, reason
	}
	current := <-w.assigned
	if ctx.Err() == nil {
		return current, nil
	}
	c.members.closeAttempt(current, errCallerDone)
	c.assign()
	return nil, reason
}

func (c *Coordinator) assign() {
	if len(c.waiting) == 0 {
		return
	}
	now := time.Now()
	candidates := c.members.candidates(now)
	c.waiting = slices.DeleteFunc(c.waiting, func(w *waiter) bool {
		current := c.members.offer(now, c.config.Policy, candidates, w)
		if current == nil {
			return false
		}
		w.assigned <- current
		return true
	})
}

func (c *Coordinator) forward(ctx context.Context, current *attempt, request Request, emit func(*tesserav1.Output) error) (Answer, error) {
	defer c.finishAttempt(current, errCallerDone)
	start := &tesserav1.Start{Messages: request.Messages, MaxTokens: request.MaxTokens, Temperature: request.Temperature, Api: request.API, Body: request.EncodedBody, Restartable: !request.Stream, Background: request.Background}
	if earlier := current.shape.earlier; earlier != nil {
		start.EarlierTurn = earlier.key[:]
	}
	if deadline, ok := ctx.Deadline(); ok {
		start.DeadlineMs = uint64(max(time.Until(deadline).Milliseconds(), 1))
	}
	if err := c.prepare(current, start); err != nil {
		return Answer{}, fmt.Errorf("%w: %w", ErrAttemptFailed, err)
	}

	offer := time.AfterFunc(c.config.OfferTimeout, func() { c.expireOffer(current) })
	defer offer.Stop()
	var text, reasoning strings.Builder
	visible := false
	var event []byte
	var held []*tesserav1.Output
	for {
		message, err := nextEvent(ctx, current)
		if err != nil && ctx.Err() != nil {
			return Answer{}, context.Cause(ctx)
		}
		if err != nil {
			return Answer{}, attemptError(visible, err)
		}
		if finished := message.GetFinished(); finished != nil {
			if finished.Outcome == tesserav1.Outcome_OUTCOME_DEADLINE_EXCEEDED {
				return Answer{}, context.DeadlineExceeded
			}
			if err := outcomeError(finished); err != nil {
				return Answer{}, attemptError(visible, err)
			}
			for _, output := range held {
				if err := emit(output); err != nil {
					return Answer{}, fmt.Errorf("deliver answer: %w", err)
				}
			}
			return Answer{Text: text.String(), Reasoning: reasoning.String(), Event: event, Finished: finished}, nil
		}
		output := message.GetOutput()
		if !request.Stream {
			if text.Len()+reasoning.Len()+len(output.GetText())+len(output.GetReasoning())+len(output.GetEvent()) > tesserav1.MaxAnswerBytes {
				return Answer{}, ErrOutputTooLong
			}
			if output.GetEvent() != nil {
				event = output.Event
			}
			text.WriteString(output.GetText())
			reasoning.WriteString(output.GetReasoning())
			continue
		}
		held = append(held, output)
		if !visible && output.GetEvent() != nil && !output.GetVisible() && len(held) < attemptEvents {
			continue
		}
		visible = true
		for _, output := range held {
			if err := emit(output); err != nil {
				return Answer{}, fmt.Errorf("deliver answer: %w", err)
			}
		}
		held = held[:0]
	}
}

func nextEvent(ctx context.Context, current *attempt) (*tesserav1.RunRequest, error) {
	select {
	case message := <-current.events:
		return message, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-current.ctx.Done():
	}
	select {
	case message := <-current.events:
		return message, nil
	default:
		return nil, context.Cause(current.ctx)
	}
}

func outcomeError(finished *tesserav1.Finished) error {
	switch finished.Outcome {
	case tesserav1.Outcome_OUTCOME_COMPLETED:
		return nil
	case tesserav1.Outcome_OUTCOME_INVALID:
		return fmt.Errorf("%w: %s", ErrInvalidRequest, finished.Detail)
	case tesserav1.Outcome_OUTCOME_REJECTED:
		return fmt.Errorf("%w: %s", errRejected, finished.Detail)
	default:
		return errors.New(finished.Detail)
	}
}

func attemptError(visible bool, err error) error {
	switch {
	case visible:
		return fmt.Errorf("%w: %w", ErrInterrupted, err)
	case errors.Is(err, ErrInvalidRequest):
		return err
	default:
		return fmt.Errorf("%w: %w", ErrAttemptFailed, err)
	}
}

func (c *Coordinator) prepare(current *attempt, start *tesserav1.Start) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if current.ended {
		return context.Cause(current.ctx)
	}
	start.ModelSha256 = current.start.ModelSha256
	current.start = start
	if !c.members.send(current) {
		c.members.closeAttempt(current, errSlowWorker)
		return errSlowWorker
	}
	return nil
}

func (c *Coordinator) expireOffer(current *attempt) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if current.claimed {
		return
	}
	c.members.closeAttempt(current, errOfferExpired)
	if owner := c.members.members[current.worker]; owner != nil && owner.session == current.session {
		owner.ignoredOffer = true
	}
	c.assign()
}

func (c *Coordinator) finishAttempt(current *attempt, cause error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.members.closeAttempt(current, cause)
	c.assign()
}

func (c *Coordinator) claim(request *tesserav1.Claim) (*attempt, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.members.claim(sessionID(request.GetSessionId()), attemptID(request.GetAttemptId()))
}

func (c *Coordinator) Run(stream grpc.BidiStreamingServer[tesserav1.RunRequest, tesserav1.RunResponse]) error {
	timeout, cancel := context.WithTimeout(stream.Context(), c.config.OfferTimeout)
	defer cancel()
	received := make(chan *tesserav1.RunRequest)
	failed := make(chan error, 1)
	c.streams.Go(func() {
		for {
			request, err := stream.Recv()
			if err != nil {
				failed <- err
				return
			}
			select {
			case received <- request:
			case <-stream.Context().Done():
				return
			}
		}
	})

	var current *attempt
	select {
	case first := <-received:
		claimed, err := c.claim(first.GetClaim())
		if err != nil {
			return status.Error(codes.Aborted, err.Error())
		}
		if allowed, bound := access.WorkerID(stream.Context()); bound && allowed != string(claimed.worker) {
			c.finishAttempt(claimed, errRevoked)
			return status.Error(codes.PermissionDenied, "this token belongs to another worker")
		}
		current = claimed
	case err := <-failed:
		return err
	case <-timeout.Done():
		return status.Error(codes.DeadlineExceeded, "attempt was not claimed")
	}
	err := c.collect(stream, current, received, failed)
	if err == nil {
		return nil
	}
	c.finishAttempt(current, err)
	return status.Error(codes.Aborted, err.Error())
}

func (c *Coordinator) collect(stream grpc.BidiStreamingServer[tesserav1.RunRequest, tesserav1.RunResponse], current *attempt, received <-chan *tesserav1.RunRequest, failed <-chan error) error {
	if err := stream.Send(&tesserav1.RunResponse{Message: &tesserav1.RunResponse_Start{Start: current.start}}); err != nil {
		return errRunLost
	}
	for {
		select {
		case <-current.ctx.Done():
			return context.Cause(current.ctx)
		case err := <-failed:
			if !errors.Is(err, io.EOF) {
				c.logger.Debug("request stream ended", "attempt", current.id, "error", err)
			}
			return errRunLost
		case message := <-received:
			if message.GetOutput() == nil && message.GetFinished() == nil {
				return errors.New("unexpected message on a claimed attempt")
			}
			if message.GetOutput() != nil {
				current.generated.Add(1)
			}
			select {
			case current.events <- message:
			case <-current.ctx.Done():
				return context.Cause(current.ctx)
			}
			if message.GetFinished() != nil {
				c.mu.Lock()
				c.members.learn(current, message.GetFinished())
				c.members.keep(current, message.GetFinished(), time.Now())
				c.members.releaseAttempt(current)
				c.assign()
				c.mu.Unlock()
				return nil
			}
		}
	}
}

func (m *membership) models() []ServedModel {
	type identity struct{ name, digest string }
	served := make(map[identity]ServedModel)
	for _, current := range m.members {
		if current.state != tesserav1.SessionState_SESSION_STATE_CONNECTED {
			continue
		}
		for _, model := range current.status.GetModels() {
			if !m.approvals.allows(model.Sha256) {
				continue
			}
			key := identity{model.Name, model.Sha256}
			known, context := served[key], int(model.ContextPerSlot)
			if known.Workers > 0 {
				context = min(context, known.Context)
			}
			served[key] = ServedModel{Name: model.Name, SHA256: model.Sha256, Context: context, Workers: known.Workers + 1,
				SavesConversations: known.SavesConversations || current.status.GetSavesConversations()}
		}
	}
	return slices.SortedFunc(maps.Values(served), func(a, b ServedModel) int {
		return cmp.Or(strings.Compare(a.Name, b.Name), strings.Compare(a.SHA256, b.SHA256))
	})
}

type candidates struct {
	workers []*scheduler.Worker
	members map[*scheduler.Worker]*member
}

func (m *membership) candidates(now time.Time) candidates {
	found := candidates{members: make(map[*scheduler.Worker]*member)}
	for _, current := range m.members {
		m.expireIfOverdue(now, current)
		left, leaving := current.cutoff(now)
		if !current.ready() || !m.responsive(now, current) || (leaving && left <= 0) {
			continue
		}
		worker := &scheduler.Worker{
			Cutoff:       left,
			ID:           string(current.worker),
			Slots:        int(current.status.GetTotalSlots()),
			Remaining:    current.remaining(now),
			LastAssigned: current.lastAssigned,
			Profile:      current.profile,
			Kept:         current.keptForConversations(),
		}
		found.workers = append(found.workers, worker)
		found.members[worker] = current
	}
	scheduler.Prepare(found.workers)
	return found
}

func (m *membership) offer(now time.Time, policy scheduler.Policy, available candidates, w *waiter) *attempt {
	work := func(worker *scheduler.Worker) (scheduler.Work, bool) {
		current := available.members[worker]
		if !current.active() || !current.serves(w.shape.digest) || !current.answers(w.shape.api) || !m.approvals.allows(w.shape.digest) || current.failedSinceHeartbeat(w.failures) || m.holds(now, current, w.shape) {
			return scheduler.Work{}, false
		}
		return m.estimate(now, current, w.shape), true
	}
	choice, found := scheduler.Choose(policy, available.workers, work)
	if !found {
		return nil
	}
	if choice.Wait > 0 {
		idle, found := scheduler.Choose(policy, available.workers, func(worker *scheduler.Worker) (scheduler.Work, bool) {
			request, eligible := work(worker)
			return request, eligible && !worker.BusyFor(request)
		})
		if found && w.patience.IsZero() {
			w.patience = now.Add(choice.Wait + idle.Finish)
		}
		if !found || now.Before(w.patience) {
			choice.Commit()
			return nil
		}
		choice = idle
	}
	chosen := available.members[choice.Worker]
	if w.shape.background && chosen.workInUse() >= chosen.workSlots() {
		choice.Commit()
		return nil
	}
	estimate := m.estimate(now, chosen, w.shape)
	if m.waitsForBackground(now, chosen, w, estimate) {
		return nil
	}
	choice.Commit()
	choice.Worker.LastAssigned = now
	chosen.lastAssigned = now
	ctx, end := context.WithCancelCause(context.Background())
	reserved := &attempt{
		id:            attemptID(rand.Text()),
		worker:        chosen.worker,
		session:       chosen.session,
		ctx:           ctx,
		end:           end,
		start:         &tesserav1.Start{ModelSha256: w.shape.digest},
		started:       now,
		events:        make(chan *tesserav1.RunRequest, attemptEvents),
		shape:         w.shape,
		work:          estimate,
		expectedReuse: chosen.reusableBytes(w.shape),
		predicted:     choice.Finish,
	}
	chosen.attempts[reserved.id] = reserved
	chosen.hold(reserved)
	return reserved
}

func (m *membership) send(current *attempt) bool {
	owner := m.members[current.worker]
	if owner == nil || owner.session != current.session {
		return false
	}
	select {
	case owner.offers <- current.id:
		return true
	default:
		return false
	}
}

func (m *membership) claim(session sessionID, id attemptID) (*attempt, error) {
	for _, owner := range m.members {
		if owner.session != session || !owner.active() {
			continue
		}
		current := owner.attempts[id]
		if current == nil || current.claimed || current.ended {
			return nil, errAttemptClosed
		}
		current.claimed = true
		return current, nil
	}
	return nil, errSessionNotActive
}

func (m *membership) closeAttempt(current *attempt, cause error) {
	if current.ended {
		return
	}
	current.ended = true
	current.end(cause)
	if !current.claimed {
		m.forget(current)
	}
}

func (m *membership) keep(current *attempt, finished *tesserav1.Finished, now time.Time) {
	owner := m.members[current.worker]
	if owner == nil || owner.session != current.session || finished.GetOutcome() != tesserav1.Outcome_OUTCOME_COMPLETED {
		return
	}
	owner.letGo(current, now, true)
	m.returns.pause(current.shape, now, m.learningWindow)
}

func (m *membership) releaseAttempt(current *attempt) {
	current.ended = true
	m.forget(current)
}

func (m *membership) forget(current *attempt) {
	if owner := m.members[current.worker]; owner != nil && owner.session == current.session {
		owner.letGo(current, time.Time{}, false)
		delete(owner.attempts, current.id)
	}
}

func (m *member) serves(digest string) bool {
	return slices.ContainsFunc(m.status.GetModels(), func(model *tesserav1.Model) bool { return model.Sha256 == digest })
}

var olderWorkerAPIs = []tesserav1.API{tesserav1.API_API_UNSPECIFIED, tesserav1.API_API_CHAT, tesserav1.API_API_MESSAGES, tesserav1.API_API_COUNT_TOKENS}

func (m *member) answers(api tesserav1.API) bool {
	apis := m.status.GetApis()
	if len(apis) == 0 {
		apis = olderWorkerAPIs
	}
	return slices.Contains(apis, api)
}

func (m *membership) answer(digest string, api tesserav1.API) bool {
	serving := false
	for _, current := range m.members {
		starting := len(current.status.GetApis()) == 0 && current.status.GetHealth() != tesserav1.RuntimeHealth_RUNTIME_HEALTH_READY
		if !current.serves(digest) || starting {
			continue
		}
		if current.answers(api) {
			return true
		}
		serving = true
	}
	return !serving
}

func (m *member) failedSinceHeartbeat(failures map[sessionID]time.Time) bool {
	failed, found := failures[m.session]
	return found && !m.lastHeartbeat.After(failed)
}

func (m *member) dropUnreported(reported []string) {
	for id, current := range m.attempts {
		if current.ended && !slices.Contains(reported, string(id)) {
			delete(m.attempts, id)
		}
	}
}

func (m *member) abandonAttempts(cause error) {
	for id, current := range m.attempts {
		current.ended = true
		current.end(cause)
		delete(m.attempts, id)
	}
}
