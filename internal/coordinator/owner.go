package coordinator

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
)

// ErrNotApproved means workers serve the model but the operator has not
// approved its file.
var ErrNotApproved = errors.New("the model file is not approved on this coordinator")

// Approvals is the operator's list of model files workers may serve. When it
// is not enforced every model is accepted.
type Approvals struct {
	Enforced bool
	// Names maps each approved sha256 digest to the name it was approved under.
	Names map[string]string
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

// unapproved lists a worker's models the operator has not approved.
func (m *membership) unapproved(current *member) []string {
	var refused []string
	for _, model := range current.status.GetModels() {
		if !m.approvals.allows(model.Sha256) {
			refused = append(refused, fmt.Sprintf("%s@%s", model.Name, model.Sha256))
		}
	}
	return refused
}

// longestMilliseconds keeps a reported duration inside time.Duration.
const longestMilliseconds = math.MaxInt64 / int64(time.Millisecond)

// noteCutoff turns the time left that the worker reported into a time on the
// coordinator's own clock, so the two clocks never have to agree.
func (m *member) noteCutoff(now time.Time) {
	if m.status.LeavesInMs == nil {
		m.leavesAt = time.Time{}
		return
	}
	left := int64(min(m.status.GetLeavesInMs(), uint64(longestMilliseconds)))
	m.leavesAt = now.Add(time.Duration(left) * time.Millisecond)
}

// cutoff returns the time left before the owner wants the machine back and
// whether the worker has an end time at all.
func (m *member) cutoff(now time.Time) (time.Duration, bool) {
	if m.leavesAt.IsZero() {
		return 0, false
	}
	return m.leavesAt.Sub(now), true
}

// longestOutput is the most tokens the request can generate on this worker:
// its own limit, bounded by the context the worker's engine actually holds.
// It returns -1 when nothing bounds the answer.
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
