package coordinator

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
)

var ErrNotApproved = errors.New("the model file is not approved on this coordinator")

type Approvals struct {
	Enforced bool
	Names    map[string]string
}

func (a Approvals) allows(digest string) bool {
	if !a.Enforced {
		return true
	}
	_, found := a.Names[digest]
	return found
}

func (a Approvals) equal(b Approvals) bool {
	if a.Enforced != b.Enforced || len(a.Names) != len(b.Names) {
		return false
	}
	for digest := range a.Names {
		if _, found := b.Names[digest]; !found {
			return false
		}
	}
	return true
}

func (m *membership) unapproved(current *member) []string {
	var refused []string
	for _, model := range current.status.GetModels() {
		if !m.approvals.allows(model.Sha256) {
			refused = append(refused, fmt.Sprintf("%s@%s", model.Name, model.Sha256))
		}
	}
	return refused
}

const longestMilliseconds = math.MaxInt64 / int64(time.Millisecond)

func (m *member) noteCutoff(now time.Time) {
	if m.status.LeavesInMs == nil {
		m.leavesAt = time.Time{}
		return
	}
	left := int64(min(m.status.GetLeavesInMs(), uint64(longestMilliseconds)))
	m.leavesAt = now.Add(time.Duration(left) * time.Millisecond)
}

func (m *member) cutoff(now time.Time) (time.Duration, bool) {
	if m.leavesAt.IsZero() {
		return 0, false
	}
	return m.leavesAt.Sub(now), true
}

func (m *member) longestOutput(s shape) int {
	limit := s.maxTokens
	index := slices.IndexFunc(m.status.GetModels(), func(model *tesserav1.Model) bool { return model.Sha256 == s.digest })
	if index >= 0 {
		if context := int(m.status.Models[index].ContextPerSlot); context > 0 && (limit <= 0 || limit > context) {
			limit = context
		}
	}
	if limit <= 0 {
		return -1
	}
	return limit
}
