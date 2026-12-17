package coordinator

import (
	"math/bits"
	"slices"
	"time"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
	"github.com/darved2305/Tessera/internal/prefix"
	"github.com/darved2305/Tessera/internal/scheduler"
)

type shape struct {
	digest     string
	prefixes   []prefix.Boundary
	parts      []prefix.Part
	api        tesserav1.API
	earlier    *turn
	maxTokens  int
	background bool
	began      time.Time
	turn       time.Time
}

type modelStatistics struct {
	tokensPerByte scheduler.Average
	capUsed       [33]scheduler.Average
}

func shapeOf(digest string, request Request) shape {
	s := shape{digest: digest, maxTokens: int(request.MaxTokens), api: request.API, background: request.Background}
	if request.API == tesserav1.API_API_COUNT_TOKENS {
		return s
	}
	if request.Body != nil {
		s.prefixes, s.parts = prefix.Outline(request.Body)
		return s
	}
	var chain prefix.Chain
	for i, message := range request.Messages {
		s.prefixes = append(s.prefixes, chain.Inside(message.Content)...)
		s.prefixes = append(s.prefixes, chain.Add(message.Role, message.Content))
		s.parts = append(s.parts, prefix.NewPart(prefix.Messages, i, message.Role, message.Content))
	}
	return s
}

func (s shape) bytes() int {
	if len(s.prefixes) == 0 {
		return 0
	}
	return s.prefixes[len(s.prefixes)-1].Bytes
}

func (m *member) reusableBytes(s shape) int {
	for i := len(s.prefixes) - 1; i >= 0; i-- {
		if _, known := m.remembered[s.prefixes[i].Key]; known {
			return s.prefixes[i].Bytes
		}
	}
	return 0
}

func (m *member) refreshMemory(reported [][]byte) {
	m.remembered = make(map[prefix.Key]struct{}, len(reported)+len(m.answered))
	for _, key := range reported {
		if len(key) == prefix.KeyBytes {
			m.remembered[prefix.Key(key)] = struct{}{}
		}
	}
	for key := range m.answered {
		m.remembered[key] = struct{}{}
	}
	m.answered = nil
}

func (m *member) refreshProfile(previous *tesserav1.WorkerStatus) {
	unchanged := slices.EqualFunc(previous.GetSpeeds(), m.status.GetSpeeds(), func(a, b *tesserav1.Speed) bool {
		return a.Concurrency == b.Concurrency && a.PromptTokensPerSecond == b.PromptTokensPerSecond &&
			a.GenerationTokensPerSecond == b.GenerationTokensPerSecond
	})
	if unchanged && m.profile != nil {
		return
	}
	var measured []scheduler.Speed
	for _, speed := range m.status.GetSpeeds() {
		measured = append(measured, scheduler.Speed{
			Concurrency:         int(speed.Concurrency),
			PromptPerSecond:     speed.PromptTokensPerSecond,
			GenerationPerSecond: speed.GenerationTokensPerSecond,
		})
	}
	m.profile = scheduler.NewProfile(measured)
}

func (m *membership) estimate(now time.Time, current *member, s shape) scheduler.Work {
	statistics := m.statisticsOf(s.digest)
	reuse, observed := current.reuse.Value()
	if !observed {
		reuse = 1
	}
	fresh := float64(s.bytes()) - reuse*float64(current.reusableBytes(s))
	expected, longest := statistics.expectedOutput(s.maxTokens), current.longestOutput(s)
	if longest > 0 {
		expected = min(expected, longest)
	}
	forgotten := 0.0
	if victim, lostBytes := current.slotFor(s); lostBytes > 0 {
		held := current.held[victim]
		if !held.background {
			forgotten = float64(lostBytes) * m.tokensPerByte(s.digest) * m.returns.chance(now.Sub(held.usedAt))
		}
	}
	return scheduler.Work{
		ForgottenTokens:  forgotten,
		PromptTokens:     int(fresh*m.tokensPerByte(s.digest)) + 1,
		OutputTokens:     expected,
		MostOutputTokens: longest,
		Background:       s.background,
	}
}

func (m *membership) statisticsOf(digest string) *modelStatistics {
	if m.statistics[digest] == nil {
		m.statistics[digest] = &modelStatistics{}
	}
	return m.statistics[digest]
}

func (s *modelStatistics) expectedOutput(limit int) int {
	share, observed := s.capUsed[bits.Len32(uint32(limit))].Value()
	if !observed {
		return max(limit, 1)
	}
	return max(int(share*float64(limit)), 1)
}

func (m *membership) tokensPerByte(digest string) float64 {
	if learned, observed := m.statisticsOf(digest).tokensPerByte.Value(); observed {
		return learned
	}
	for _, current := range m.members {
		for _, model := range current.status.GetModels() {
			if model.Sha256 == digest && model.TokensPerByte > 0 {
				return model.TokensPerByte
			}
		}
	}
	return 1
}

func (m *membership) learn(current *attempt, finished *tesserav1.Finished) {
	owner := m.members[current.worker]
	if owner == nil || owner.session != current.session || finished.GetOutcome() != tesserav1.Outcome_OUTCOME_COMPLETED {
		return
	}
	statistics := m.statisticsOf(current.shape.digest)
	if bytes := current.shape.bytes(); bytes > 0 && finished.PromptTokens > 0 {
		statistics.tokensPerByte.Add(float64(finished.PromptTokens)/float64(bytes), m.learningWindow)
	}
	if limit := current.shape.maxTokens; limit > 0 {
		statistics.capUsed[bits.Len32(uint32(limit))].Add(float64(finished.GeneratedTokens)/float64(limit), m.learningWindow)
	}
	if current.expectedReuse > 0 {
		expected := float64(current.expectedReuse) * m.tokensPerByte(current.shape.digest)
		owner.reuse.Add(min(float64(finished.CachedPromptTokens)/expected, 1), m.learningWindow)
	}
	if owner.remembered == nil {
		owner.remembered = make(map[prefix.Key]struct{}, len(current.shape.prefixes))
	}
	if owner.answered == nil {
		owner.answered = make(map[prefix.Key]struct{}, len(current.shape.prefixes))
	}
	for _, boundary := range current.shape.prefixes {
		owner.remembered[boundary.Key] = struct{}{}
		owner.answered[boundary.Key] = struct{}{}
	}
}

func (m *member) remaining(now time.Time) []time.Duration {
	var remaining []time.Duration
	for _, current := range m.attempts {
		remaining = append(remaining, m.left(now, current))
	}
	return remaining
}

func (m *member) left(now time.Time, current *attempt) time.Duration {
	speed, known := m.profile.At(len(m.attempts))
	if current.ended || !known {
		return time.Millisecond
	}
	generated := int(current.generated.Load())
	left := float64(max(current.work.OutputTokens-generated, 1)) / speed.GenerationPerSecond
	if generated == 0 {
		prefill := float64(current.work.PromptTokens) / speed.PromptPerSecond
		left += max(prefill-now.Sub(current.started).Seconds(), 0)
	}
	return time.Duration(left * float64(time.Second))
}
