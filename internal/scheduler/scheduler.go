package scheduler

import (
	"cmp"
	"time"
)

type Candidate struct {
	WorkerID     string
	Slots        int
	Reserved     int
	LastAssigned time.Time
}

func LeastLoaded(candidates []Candidate) (int, bool) {
	best := -1
	for i, candidate := range candidates {
		if candidate.Reserved >= candidate.Slots {
			continue
		}
		if best < 0 || compare(candidate, candidates[best]) < 0 {
			best = i
		}
	}
	return best, best >= 0
}

func compare(a, b Candidate) int {
	return cmp.Or(
		cmp.Compare(a.Reserved*b.Slots, b.Reserved*a.Slots),
		a.LastAssigned.Compare(b.LastAssigned),
		cmp.Compare(a.WorkerID, b.WorkerID),
	)
}
