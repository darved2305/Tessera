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
	MatchingTokens(ctx context.Context, earlier, current map[string]any) (int, error)
}

const rereadSlack = 8

type Place int

const (
	InSlot Place = iota + 1
	OnDisk
	InUse
	Branched
	Gone
)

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
	opened time.Time

	mu              sync.Mutex
	slots           []slot
	disk            *archive
	promptPerSecond float64
	habits          habits
}

type slot struct {
	busy       bool
	continued  bool
	background bool
	boundaries []prefix.Boundary
	using      []prefix.Boundary
	body       map[string]any
	prompt     int
	tokens     int
	usedAt     time.Time
}

func (s slot) worth() int {
	switch {
	case len(s.boundaries) == 0:
		return 0
	case s.background:
		return 1
	default:
		return 2
	}
}

func Open(engine Engine, slots int, promptPerSecond float64, config Config, logger *slog.Logger) (*Memory, error) {
	m := &Memory{engine: engine, config: config, logger: logger, opened: time.Now(), slots: make([]slot, slots), promptPerSecond: promptPerSecond, habits: newHabits(slots)}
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

func (m *Memory) Age() time.Duration { return time.Since(m.opened) }

func (m *Memory) Find(key prefix.Key) Place {
	m.mu.Lock()
	defer m.mu.Unlock()
	has := func(boundaries []prefix.Boundary) bool {
		return slices.ContainsFunc(boundaries, func(boundary prefix.Boundary) bool { return boundary.Key == key })
	}
	latest := func(s slot) bool { return len(s.boundaries) > 1 && s.boundaries[len(s.boundaries)-2].Key == key }
	switch {
	case slices.ContainsFunc(m.slots, latest):
		return InSlot
	case m.disk != nil && slices.Contains(m.disk.keys(), key):
		return OnDisk
	case slices.ContainsFunc(m.slots, func(s slot) bool { return has(s.using) }):
		return InUse
	case slices.ContainsFunc(m.slots, func(s slot) bool { return has(s.boundaries) }):
		return Branched
	default:
		return Gone
	}
}

func (m *Memory) Chat(ctx context.Context, request engine.ChatRequest, emit func(string) error) (engine.Result, error) {
	var chain prefix.Chain
	var boundaries []prefix.Boundary
	var parts []prefix.Part
	for i, message := range request.Messages {
		boundaries = append(boundaries, chain.Inside(message.Content)...)
		boundaries = append(boundaries, chain.Add(message.Role, message.Content))
		parts = append(parts, prefix.NewPart(prefix.Messages, i, message.Role, message.Content))
	}
	body := map[string]any{"messages": request.Messages}
	return m.inSlot(ctx, prefix.NewConversation(boundaries, parts), body, request.Background, func(chosen *int) (engine.Result, prefix.Boundary, error) {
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
	boundaries, parts := prefix.Outline(request.Body)
	var body map[string]any
	if request.Path == engine.ChatPath {
		body = request.Body
	}
	return m.inSlot(ctx, prefix.NewConversation(boundaries, parts), body, request.Background, func(chosen *int) (engine.Result, prefix.Boundary, error) {
		request.Slot = chosen
		result, err := m.engine.Forward(ctx, request, emit)
		unknown := prefix.Boundary{Key: prefix.Key([]byte(rand.Text())[:prefix.KeyBytes])}
		if len(boundaries) > 0 {
			unknown.Bytes = boundaries[len(boundaries)-1].Bytes
		}
		return result, unknown, err
	})
}

func (m *Memory) inSlot(ctx context.Context, wanted prefix.Conversation, body map[string]any, background bool, generate func(*int) (engine.Result, prefix.Boundary, error)) (engine.Result, error) {
	chosen, earlier, err := m.acquire(ctx, wanted)
	if err != nil {
		return engine.Result{}, err
	}
	result, reply, err := generate(&chosen)
	kept := slot{boundaries: append(wanted.Boundaries, reply), body: body, prompt: earlier.prompt, tokens: earlier.tokens,
		background: background, continued: earlier.continued || continues(earlier.boundaries, wanted.Boundaries)}
	if err != nil {
		if result.FirstVisibleText == nil {
			kept = earlier
		}
		m.release(chosen, kept)
		return result, err
	}
	m.measure(&kept, result.Timings)
	if !kept.continued && !background && len(wanted.Boundaries) > 0 {
		m.mu.Lock()
		m.habits.ended(wanted.Boundaries[len(wanted.Boundaries)-1].Key)
		m.mu.Unlock()
	}
	m.release(chosen, kept)
	if body != nil && earlier.body != nil && result.Timings.CachedPromptTokens+rereadSlack < earlier.prompt {
		matching, err := m.engine.MatchingTokens(ctx, earlier.body, body)
		if err != nil {
			m.logger.Debug("prompts were not compared", "error", err)
			return result, nil
		}
		result.MatchingTokens = &matching
	}
	return result, nil
}

func (m *Memory) SaveAll(ctx context.Context) { m.saveSlots(ctx, func(slot) bool { return true }) }

func (m *Memory) SaveContinued(ctx context.Context) {
	m.saveSlots(ctx, func(kept slot) bool { return kept.continued })
}

func (m *Memory) saveSlots(ctx context.Context, wanted func(slot) bool) {
	for i := range m.slots {
		m.mu.Lock()
		victim := m.slots[i]
		m.mu.Unlock()
		if !victim.busy && wanted(victim) {
			m.save(ctx, i, victim, 1)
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

func (m *Memory) acquire(ctx context.Context, wanted prefix.Conversation) (int, slot, error) {
	m.mu.Lock()
	m.habits.asked(wanted.Boundaries)
	chosen, matched := m.warmest(wanted.Boundaries)
	continued := matched > 0
	lost := 0
	if !continued {
		chosen, matched, lost = m.closest(wanted)
	}
	var saved *entry
	if m.disk != nil {
		saved = m.disk.find(wanted.Boundaries, matched)
	}
	if saved != nil || matched == 0 {
		chosen, matched, continued = m.coldest(), 0, false
	}
	if chosen < 0 {
		m.mu.Unlock()
		return 0, slot{}, errors.New("every engine slot is busy")
	}
	victim := m.slots[chosen]
	m.slots[chosen] = slot{busy: true, using: wanted.Boundaries}
	if saved != nil {
		saved.users++
	}
	m.mu.Unlock()

	switch {
	case continued:
	case matched > 0:
		m.save(ctx, chosen, victim, float64(lost)/float64(matched+lost))
		victim.body, victim.continued = nil, false
	default:
		m.save(ctx, chosen, victim, 1)
		victim = slot{}
	}
	if saved != nil {
		victim.continued = true
		m.restore(ctx, chosen, saved)
	}
	if err := ctx.Err(); err != nil {
		m.release(chosen, victim)
		return 0, slot{}, err
	}
	return chosen, victim, nil
}

func (m *Memory) warmest(boundaries []prefix.Boundary) (int, int) {
	best, matched := -1, 0
	for i := range m.slots {
		if m.slots[i].busy || !continues(m.slots[i].boundaries, boundaries) {
			continue
		}
		if bytes, _ := prefix.Shared(m.slots[i].boundaries, boundaries); bytes > matched {
			best, matched = i, bytes
		}
	}
	return best, matched
}

func (m *Memory) closest(wanted prefix.Conversation) (int, int, int) {
	best, matched, lost := -1, 0, 0
	for i := range m.slots {
		if m.slots[i].busy {
			continue
		}
		shared, rest, worthwhile := wanted.CanReplace(m.slots[i].boundaries)
		if worthwhile && (shared > matched || shared == matched && m.slots[i].usedAt.Before(m.slots[best].usedAt)) {
			best, matched, lost = i, shared, rest
		}
	}
	return best, matched, lost
}

func (m *Memory) coldest() int {
	best := -1
	for i := range m.slots {
		if m.slots[i].busy {
			continue
		}
		if best < 0 || cmp.Or(cmp.Compare(m.slots[i].worth(), m.slots[best].worth()), m.slots[i].usedAt.Compare(m.slots[best].usedAt)) < 0 {
			best = i
		}
	}
	return best
}

func (m *Memory) measure(kept *slot, timings engine.Timings) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if timings.ProcessedPromptTokens > 1 && timings.PromptPerSecond > 0 {
		m.promptPerSecond = max(timings.PromptPerSecond, m.promptPerSecond)
	}
	kept.prompt = timings.CachedPromptTokens + timings.ProcessedPromptTokens
	kept.tokens = kept.prompt + timings.GeneratedTokens
}

func (m *Memory) release(chosen int, kept slot) {
	m.mu.Lock()
	defer m.mu.Unlock()
	kept.busy, kept.usedAt = false, time.Now()
	m.slots[chosen] = kept
}

func (m *Memory) save(ctx context.Context, index int, victim slot, lostShare float64) {
	if m.disk == nil || len(victim.boundaries) == 0 || victim.background {
		return
	}
	m.mu.Lock()
	if !victim.continued {
		lostShare *= m.habits.chance()
	}
	worthwhile := m.promptPerSecond > 0 && lostShare*float64(victim.tokens)/m.promptPerSecond >= m.config.MinSaving.Seconds()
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

func (c Config) Validate() error {
	if c.Directory == "" {
		return nil
	}
	if c.LimitBytes <= 0 || c.HourlyBytes <= 0 || c.MinFreeBytes < 0 || c.MaxAge <= 0 || c.TransferTimeout <= 0 || c.MinSaving < 0 {
		return fmt.Errorf("conversation memory limits must be positive")
	}
	return nil
}
