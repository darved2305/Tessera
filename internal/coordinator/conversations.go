package coordinator

import (
	"maps"
	"math"
	"slices"
	"time"

	"github.com/darved2305/Tessera/internal/prefix"
	"github.com/darved2305/Tessera/internal/scheduler"
)

const (
	mostConversations = 4096
	hopelessGaps      = 5
	enoughGaps        = 10
	unknownShare      = 0.5
)

type heldConversation struct {
	prefixes []prefix.Boundary
	attempt  attemptID
	usedAt   time.Time

	background bool
}

func (h heldConversation) last() prefix.Boundary { return h.prefixes[len(h.prefixes)-1] }

func (m *member) slotFor(s shape) (taken int, lostBytes int) {
	wanted := prefix.NewConversation(s.prefixes, s.parts)
	oldest, closest, most, rest := -1, -1, 0, 0
	sooner := func(a, b heldConversation) bool {
		if a.background != b.background {
			return a.background
		}
		return a.usedAt.Before(b.usedAt)
	}
	for i, held := range m.held {
		if held.attempt != "" {
			continue
		}
		if continued(s.prefixes, held.last().Key) {
			return i, 0
		}
		shared, lost, worthwhile := wanted.CanReplace(held.prefixes)
		if worthwhile && (shared > most || shared == most && held.usedAt.Before(m.held[closest].usedAt)) {
			closest, most, rest = i, shared, lost
		}
		if oldest < 0 || sooner(held, m.held[oldest]) {
			oldest = i
		}
	}
	switch {
	case closest >= 0:
		return closest, rest
	case oldest < 0 || len(m.held) < int(m.status.GetTotalSlots()):
		return -1, 0
	default:
		return oldest, m.held[oldest].last().Bytes
	}
}

func (m *member) hold(current *attempt) {
	if len(current.shape.prefixes) == 0 {
		return
	}
	taken, lostBytes := m.slotFor(current.shape)
	var lost []prefix.Boundary
	if taken >= 0 {
		lost = m.held[taken].prefixes
		m.held = slices.Delete(m.held, taken, taken+1)
	}
	m.held = append(m.held, heldConversation{prefixes: current.shape.prefixes, attempt: current.id, background: current.shape.background})
	if lostBytes > 0 && !m.status.GetSavesConversations() {
		m.forgetPrefixes(lost)
	}
}

func (m *member) forgetPrefixes(lost []prefix.Boundary) {
	for _, boundary := range lost {
		if !slices.ContainsFunc(m.held, func(held heldConversation) bool { return continued(held.prefixes, boundary.Key) }) {
			delete(m.remembered, boundary.Key)
		}
	}
}

func (m *member) letGo(current *attempt, now time.Time, kept bool) {
	index := slices.IndexFunc(m.held, func(held heldConversation) bool { return held.attempt == current.id })
	if index < 0 {
		return
	}
	if !kept {
		m.held = slices.Delete(m.held, index, index+1)
		return
	}
	m.held[index].attempt, m.held[index].usedAt = "", now
}

func (m *member) dropForgotten() {
	m.held = slices.DeleteFunc(m.held, func(held heldConversation) bool {
		_, known := m.remembered[held.last().Key]
		return held.attempt == "" && !known
	})
}

func (m *membership) holds(now time.Time, current *member, s shape) bool {
	if !s.background || m.maxHold == 0 {
		return false
	}
	taken, lostBytes := current.slotFor(s)
	if lostBytes == 0 || current.held[taken].background {
		return false
	}
	return now.Sub(current.held[taken].usedAt) < m.returns.patience(m.maxHold)
}

func (m *membership) waitsForBackground(now time.Time, current *member, w *waiter, work scheduler.Work) bool {
	speed, known := current.profile.At(1)
	if w.shape.background || work.ForgottenTokens == 0 || !known {
		return false
	}
	loss := time.Duration(work.ForgottenTokens / speed.PromptPerSecond * float64(time.Second))
	soonest := loss
	for _, running := range current.attempts {
		if running.shape.background && !running.ended {
			soonest = min(soonest, current.left(now, running))
		}
	}
	if soonest >= loss {
		return false
	}
	if w.giveUp.IsZero() {
		w.giveUp = now.Add(loss)
	}
	return now.Before(w.giveUp)
}

func continued(prefixes []prefix.Boundary, last prefix.Key) bool {
	return slices.ContainsFunc(prefixes, func(boundary prefix.Boundary) bool { return boundary.Key == last })
}

type pausedConversation struct {
	began, since time.Time
}

type returns struct {
	paused map[prefix.Key]pausedConversation
	share  scheduler.Average
	gap    scheduler.Average
	seen   int
}

func (r *returns) pause(s shape, now time.Time, window int) {
	if len(s.prefixes) == 0 || s.background {
		return
	}
	r.giveUp(now, window)
	if r.paused == nil {
		r.paused = make(map[prefix.Key]pausedConversation)
	}
	r.paused[s.prefixes[len(s.prefixes)-1].Key] = pausedConversation{began: s.began, since: now}
}

func (r *returns) giveUp(now time.Time, window int) {
	gap, observed := r.gap.Value()
	crowded := len(r.paused) >= mostConversations
	if !observed && !crowded {
		return
	}
	longest := time.Duration(hopelessGaps * gap * float64(time.Second))
	if crowded {
		var idle []time.Duration
		for _, paused := range r.paused {
			idle = append(idle, now.Sub(paused.since))
		}
		slices.Sort(idle)
		if middle := idle[len(idle)/2]; !observed || middle < longest {
			longest = middle
		}
	}
	maps.DeleteFunc(r.paused, func(_ prefix.Key, paused pausedConversation) bool {
		if now.Sub(paused.since) < longest {
			return false
		}
		r.share.Add(0, window)
		return true
	})
}

func (r *returns) arrive(s *shape, now time.Time, headStart time.Duration, window int) {
	s.began, s.turn = now, now
	if s.background {
		return
	}
	for i := len(s.prefixes) - 1; i >= 0; i-- {
		if paused, known := r.paused[s.prefixes[i].Key]; known {
			delete(r.paused, s.prefixes[i].Key)
			r.share.Add(1, window)
			r.gap.Add(now.Sub(paused.since).Seconds(), window)
			r.seen = min(r.seen+1, enoughGaps)
			s.began = paused.began
			s.turn = now.Add(-min(now.Sub(paused.began), headStart))
			return
		}
	}
}

func (r *returns) patience(longest time.Duration) time.Duration {
	gap, observed := r.gap.Value()
	if !observed || r.seen < enoughGaps {
		return longest
	}
	return min(time.Duration(hopelessGaps*gap*float64(time.Second)), longest)
}

func (r *returns) chance(idle time.Duration) float64 {
	share, observed := r.share.Value()
	if !observed {
		return unknownShare
	}
	gap, observed := r.gap.Value()
	if !observed {
		return share
	}
	still := share * math.Exp(-idle.Seconds()/max(gap, 1e-3))
	return still / max(1-share+still, 1e-9)
}
