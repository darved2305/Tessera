package jobs

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/darved2305/Tessera/internal/batch"
)

const (
	saveTimeout    = 5 * time.Second
	forgetInterval = 10 * time.Minute
)

type Config struct {
	MaxTries  int
	RetryBase time.Duration
	RetryMax  time.Duration
	Interval  time.Duration
	KeepFor   time.Duration
}

type (
	Execute func(ctx context.Context, path string, body []byte) *batch.Response
	Load    func() (slots, wanted int)
)

type Runner struct {
	store   *Store
	execute Execute
	load    Load
	config  Config
	logger  *slog.Logger
	wake    chan struct{}

	mu      sync.Mutex
	running map[int64]runningItem
	absent  map[string]time.Time
	items   sync.WaitGroup
}

type runningItem struct {
	batch string
	stop  context.CancelFunc
}

func NewRunner(store *Store, execute Execute, load Load, config Config, logger *slog.Logger) *Runner {
	return &Runner{store: store, execute: execute, load: load, config: config, logger: logger, wake: make(chan struct{}, 1),
		running: make(map[int64]runningItem), absent: make(map[string]time.Time)}
}

func (r *Runner) Submit(ctx context.Context, key string, input [sha256.Size]byte, deadline time.Time, items []batch.Item) (Batch, bool, error) {
	id, repeated, err := r.store.Accept(ctx, time.Now(), key, input, deadline, items)
	if err != nil {
		return Batch{}, false, err
	}
	if !repeated {
		r.logger.Info("batch accepted", "batch", id, "requests", len(items), "deadline", deadline.Round(time.Second))
	}
	r.poke()
	accepted, err := r.store.Get(ctx, id)
	return accepted, repeated, err
}

func (r *Runner) Get(ctx context.Context, id string) (Batch, error) { return r.store.Get(ctx, id) }

func (r *Runner) List(ctx context.Context) ([]Batch, error) { return r.store.List(ctx) }

func (r *Runner) Results(ctx context.Context, id string, after int) ([]json.RawMessage, error) {
	return r.store.Results(ctx, id, after)
}

func (r *Runner) Cancel(ctx context.Context, id string) (Batch, error) {
	if err := r.store.Cancel(ctx, time.Now(), id); err != nil {
		return Batch{}, err
	}
	r.stopBatch(id)
	return r.store.Get(ctx, id)
}

func (r *Runner) poke() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

func (r *Runner) stopBatch(id string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, item := range r.running {
		if item.batch == id {
			item.stop()
		}
	}
}

func (r *Runner) Run(ctx context.Context) {
	defer r.items.Wait()
	ticker := time.NewTicker(r.config.Interval)
	defer ticker.Stop()
	var forgotten time.Time
	broken := false
	for {
		err := r.step(ctx)
		if err == nil && time.Since(forgotten) >= forgetInterval {
			forgotten = time.Now()
			_, err = r.store.forget(ctx, forgotten.Add(-r.config.KeepFor))
		}
		if err != nil && ctx.Err() == nil && !broken {
			r.logger.Error("saved batches are paused", "error", err)
		}
		if err == nil && broken {
			r.logger.Info("saved batches continue")
		}
		broken = err != nil
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-r.wake:
		}
	}
}

func (r *Runner) step(ctx context.Context) error {
	overdue, err := r.store.closeOverdue(ctx, time.Now())
	if err != nil {
		return err
	}
	for _, id := range overdue {
		r.logger.Warn("batch reached its deadline", "batch", id)
		r.stopBatch(id)
	}
	for r.spare() > 0 {
		next, err := r.store.claim(ctx, time.Now(), r.absentModels())
		if err != nil || next == nil {
			return err
		}
		limited, stop := context.WithDeadline(ctx, next.until)
		r.mu.Lock()
		r.running[next.number] = runningItem{batch: next.batch, stop: stop}
		r.mu.Unlock()
		r.items.Go(func() {
			defer stop()
			r.run(ctx, limited, next)
			r.mu.Lock()
			delete(r.running, next.number)
			r.mu.Unlock()
			r.poke()
		})
	}
	return nil
}

func (r *Runner) spare() int {
	slots, wanted := r.load()
	r.mu.Lock()
	defer r.mu.Unlock()
	others := max(wanted-len(r.running), 0)
	return slots - others - len(r.running)
}

func (r *Runner) absentModels() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	maps.DeleteFunc(r.absent, func(_ string, until time.Time) bool { return !until.After(now) })
	return slices.Collect(maps.Keys(r.absent))
}

func (r *Runner) run(ctx, limited context.Context, taken *claim) {
	response := r.execute(limited, taken.item.URL, taken.item.Body)
	status := response.StatusCode
	unavailable := status == http.StatusTooManyRequests || status == http.StatusServiceUnavailable
	outcome := batch.Outcome{CustomID: taken.item.CustomID, Run: taken.batch, Request: taken.item.Fingerprint(), Tries: taken.tries,
		DurationMS: time.Since(taken.started).Milliseconds()}
	switch {
	case batch.Retryable(status) && ctx.Err() != nil:
		r.save(ctx, taken, func(saving context.Context) error {
			return r.store.giveBack(saving, taken, time.Time{}, false, "")
		})
	case unavailable:
		wait := time.Now().Add(batch.Backoff(r.config.RetryMax, r.config.RetryMax, 1))
		r.mu.Lock()
		r.absent[taken.item.Model()] = wait
		r.mu.Unlock()
		r.save(ctx, taken, func(saving context.Context) error {
			return r.store.giveBack(saving, taken, wait, false, response.Problem())
		})
	case batch.Retryable(status) && taken.tries < r.config.MaxTries:
		wait := time.Now().Add(batch.Backoff(r.config.RetryBase, r.config.RetryMax, taken.tries))
		r.save(ctx, taken, func(saving context.Context) error {
			return r.store.giveBack(saving, taken, wait, true, response.Problem())
		})
	default:
		outcome.Response = response
		if batch.Retryable(status) {
			outcome.Response = nil
			outcome.Error = &batch.Failure{Code: http.StatusText(status), Message: response.Problem()}
		}
		r.save(ctx, taken, func(saving context.Context) error {
			return r.store.finish(saving, time.Now(), taken, outcome)
		})
	}
}

func (r *Runner) save(ctx context.Context, taken *claim, write func(context.Context) error) {
	for try := 1; ; try++ {
		saving, cancel := context.WithTimeout(context.WithoutCancel(ctx), saveTimeout)
		err := write(saving)
		cancel()
		if err == nil || errors.Is(err, errClaimClosed) {
			return
		}
		r.logger.Error("a batch result is not saved yet", "batch", taken.batch, "error", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(batch.Backoff(r.config.RetryBase, r.config.RetryMax, try)):
		}
	}
}
