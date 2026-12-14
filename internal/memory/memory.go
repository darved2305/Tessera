package memory

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/darved2305/Tessera/internal/engine"
	"github.com/darved2305/Tessera/internal/prefix"
)

type Engine interface {
	Chat(ctx context.Context, request engine.ChatRequest, emit func(string) error) (engine.Result, error)
	Forward(ctx context.Context, request engine.ForwardRequest, emit func(engine.ForwardEvent) error) (engine.Result, error)
	SaveSlot(ctx context.Context, slot int, file string) error
	RestoreSlot(ctx context.Context, slot int, file string) error
}

type Config struct {
	Directory       string
	Identity        string
	LimitBytes      int64
	MinFreeBytes    int64
	HourlyBytes     int64
	MaxAge          time.Duration
	MinSaving       time.Duration
	TransferTimeout time.Duration
}

type Memory struct {
	engine Engine
	config Config
	logger *slog.Logger

	mu              sync.Mutex
	slots           []slot
	disk            *archive
	promptPerSecond float64
}

type slot struct {
	busy       bool
	boundaries []prefix.Boundary
	tokens     int
	usedAt     time.Time
}

func Open(engine Engine, slots int, promptPerSecond float64, config Config, logger *slog.Logger) (*Memory, error) {
	m := &Memory{engine: engine, config: config, logger: logger, slots: make([]slot, slots), promptPerSecond: promptPerSecond}
	if config.Directory == "" {
		return m, nil
	}
	disk, err := openArchive(config)
	if err != nil {
		return nil, err
	}
	m.disk = disk
	return m, nil
}

func (m *Memory) Keys() []prefix.Key {
	m.mu.Lock()
	defer m.mu.Unlock()
	var keys []prefix.Key
	for i := range m.slots {
		for _, boundary := range m.slots[i].boundaries {
			keys = append(keys, boundary.Key)
		}
	}
	if m.disk != nil {
		keys = append(keys, m.disk.keys()...)
	}
	slices.SortFunc(keys, func(a, b prefix.Key) int { return slices.Compare(a[:], b[:]) })
	return slices.Compact(keys)
}

func (m *Memory) Chat(ctx context.Context, request engine.ChatRequest, emit func(string) error) (engine.Result, error) {
	var chain prefix.Chain
	var boundaries []prefix.Boundary
	for _, message := range request.Messages {
		boundaries = append(boundaries, chain.Add(message.Role, message.Content))
	}
	return m.inSlot(ctx, boundaries, func(chosen *int) (engine.Result, prefix.Boundary, error) {
		request.Slot = chosen
		var answer strings.Builder
		result, err := m.engine.Chat(ctx, request, func(text string) error {
			answer.WriteString(text)
			return emit(text)
		})
		return result, chain.Add("assistant", answer.String()), err
	})
}

func (m *Memory) Forward(ctx context.Context, request engine.ForwardRequest, emit func(engine.ForwardEvent) error) (engine.Result, error) {
	if request.Path == engine.CountTokensPath {
		return m.engine.Forward(ctx, request, emit)
	}
	boundaries := prefix.OfBody(request.Body)
	return m.inSlot(ctx, boundaries, func(chosen *int) (engine.Result, prefix.Boundary, error) {
		request.Slot = chosen
		result, err := m.engine.Forward(ctx, request, emit)
		unknown := prefix.Boundary{Key: prefix.Key([]byte(rand.Text())[:prefix.KeyBytes])}
		if len(boundaries) > 0 {
			unknown.Bytes = boundaries[len(boundaries)-1].Bytes
		}
		return result, unknown, err
	})
}

func (m *Memory) inSlot(ctx context.Context, boundaries []prefix.Boundary, generate func(*int) (engine.Result, prefix.Boundary, error)) (engine.Result, error) {
	chosen, err := m.acquire(ctx, boundaries)
	if err != nil {
		return engine.Result{}, err
	}
	result, reply, err := generate(&chosen)
	if err != nil {
		m.release(chosen, nil, result)
		return result, err
	}
	m.release(chosen, append(boundaries, reply), result)
	return result, nil
}

func (m *Memory) SaveAll(ctx context.Context) {
	for i := range m.slots {
		m.mu.Lock()
		victim := m.slots[i]
		m.mu.Unlock()
		if !victim.busy {
			m.save(ctx, i, victim)
		}
	}
}

func (m *Memory) Expire(now time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.disk != nil {
		m.report(m.disk.expire(now))
	}
}

func (m *Memory) acquire(ctx context.Context, boundaries []prefix.Boundary) (int, error) {
	m.mu.Lock()
	chosen, matched := m.warmest(boundaries)
	var saved *entry
	if m.disk != nil {
		saved = m.disk.find(boundaries, matched)
	}
	if saved != nil || matched == 0 {
		chosen = m.coldest()
	}
	if chosen < 0 {
		m.mu.Unlock()
		return 0, errors.New("every engine slot is busy")
	}
	victim := m.slots[chosen]
	m.slots[chosen] = slot{busy: true}
	if saved != nil {
		saved.users++
	}
	m.mu.Unlock()

	if saved != nil || matched == 0 {
		m.save(ctx, chosen, victim)
	}
	if saved != nil {
		m.restore(ctx, chosen, saved)
	}
	if err := ctx.Err(); err != nil {
		m.release(chosen, nil, engine.Result{})
		return 0, err
	}
	return chosen, nil
}

func (m *Memory) warmest(boundaries []prefix.Boundary) (int, int) {
	best, matched := -1, 0
	for i := range m.slots {
		if m.slots[i].busy || !continues(m.slots[i].boundaries, boundaries) {
			continue
		}
		if bytes := commonBytes(m.slots[i].boundaries, boundaries); bytes > matched {
			best, matched = i, bytes
		}
	}
	return best, matched
}

func (m *Memory) coldest() int {
	best := -1
	for i := range m.slots {
		if m.slots[i].busy {
			continue
		}
		if best < 0 || cmp.Or(cmp.Compare(min(len(m.slots[i].boundaries), 1), min(len(m.slots[best].boundaries), 1)),
			m.slots[i].usedAt.Compare(m.slots[best].usedAt)) < 0 {
			best = i
		}
	}
	return best
}

func (m *Memory) release(chosen int, boundaries []prefix.Boundary, result engine.Result) {
	m.mu.Lock()
	defer m.mu.Unlock()
	timings := result.Timings
	if timings.ProcessedPromptTokens > 1 && timings.PromptPerSecond > 0 && boundaries != nil {
		m.promptPerSecond = max(timings.PromptPerSecond, m.promptPerSecond)
	}
	m.slots[chosen] = slot{
		boundaries: boundaries,
		tokens:     timings.CachedPromptTokens + timings.ProcessedPromptTokens + timings.GeneratedTokens,
		usedAt:     time.Now(),
	}
}

func (m *Memory) save(ctx context.Context, index int, victim slot) {
	if m.disk == nil || len(victim.boundaries) == 0 {
		return
	}
	m.mu.Lock()
	worthwhile := m.promptPerSecond > 0 && float64(victim.tokens)/m.promptPerSecond >= m.config.MinSaving.Seconds()
	var pending *entry
	var err error
	if worthwhile && !m.disk.holds(victim.boundaries) {
		pending, err = m.disk.reserve(time.Now(), victim.boundaries, victim.tokens)
	}
	m.mu.Unlock()
	if err != nil {
		m.logger.Debug("conversation was not saved", "reason", err)
		return
	}
	if pending == nil {
		return
	}
	limited, cancel := context.WithTimeout(ctx, m.config.TransferTimeout)
	defer cancel()
	err = m.engine.SaveSlot(limited, index, pending.File)
	m.mu.Lock()
	defer m.mu.Unlock()
	if err != nil {
		m.disk.abandon(pending)
		m.logger.Warn("save conversation", "error", err)
		return
	}
	m.report(m.disk.commit(time.Now(), pending))
}

func (m *Memory) restore(ctx context.Context, index int, saved *entry) {
	limited, cancel := context.WithTimeout(ctx, m.config.TransferTimeout)
	defer cancel()
	err := m.engine.RestoreSlot(limited, index, saved.File)
	m.mu.Lock()
	defer m.mu.Unlock()
	saved.users--
	saved.UsedAt = time.Now()
	if err != nil && ctx.Err() == nil {
		m.disk.remove(saved)
		m.logger.Warn("restore conversation", "error", err)
	}
}

func (m *Memory) report(err error) {
	if err != nil {
		m.logger.Warn("update saved conversations", "error", err)
	}
}

func continues(known, wanted []prefix.Boundary) bool {
	prompt := max(len(known)-1, 1)
	return len(known) > 0 && len(wanted) >= prompt && known[prompt-1].Key == wanted[prompt-1].Key
}

func commonBytes(known, wanted []prefix.Boundary) int {
	bytes := 0
	for i := range min(len(known), len(wanted)) {
		if known[i].Key != wanted[i].Key {
			break
		}
		bytes = known[i].Bytes
	}
	return bytes
}

func (c Config) Validate() error {
	if c.Directory == "" {
		return nil
	}
	if c.LimitBytes <= 0 || c.HourlyBytes <= 0 || c.MinFreeBytes < 0 || c.MaxAge <= 0 || c.TransferTimeout <= 0 || c.MinSaving < 0 {
		return fmt.Errorf("conversation memory limits must be positive")
	}
	return nil
}
