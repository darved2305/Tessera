package scheduler

import (
	"testing"
	"time"
)

func TestLeastLoaded(t *testing.T) {
	now := time.Now()
	for name, test := range map[string]struct {
		candidates []Candidate
		want       string
	}{
		"nothing":             {nil, ""},
		"all full":            {[]Candidate{{WorkerID: "a", Slots: 1, Reserved: 1}, {WorkerID: "b"}}, ""},
		"fewest requests":     {[]Candidate{{WorkerID: "a", Slots: 4, Reserved: 3}, {WorkerID: "b", Slots: 4, Reserved: 1}}, "b"},
		"relative to size":    {[]Candidate{{WorkerID: "a", Slots: 2, Reserved: 1}, {WorkerID: "b", Slots: 8, Reserved: 2}}, "b"},
		"full worker skipped": {[]Candidate{{WorkerID: "a", Slots: 1, Reserved: 1}, {WorkerID: "b", Slots: 4, Reserved: 3}}, "b"},
		"longest rested":      {[]Candidate{{WorkerID: "a", Slots: 1, LastAssigned: now}, {WorkerID: "b", Slots: 1, LastAssigned: now.Add(-time.Second)}}, "b"},
		"stable tie":          {[]Candidate{{WorkerID: "b", Slots: 1}, {WorkerID: "a", Slots: 1}}, "a"},
	} {
		t.Run(name, func(t *testing.T) {
			got := ""
			if index, ok := LeastLoaded(test.candidates); ok {
				got = test.candidates[index].WorkerID
			}
			if got != test.want {
				t.Fatalf("got %q, want %q", got, test.want)
			}
		})
	}
}
