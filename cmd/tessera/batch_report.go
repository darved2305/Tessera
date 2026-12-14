package main

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/darved2305/Tessera/internal/batch"
)

type batchReport struct {
	total, skipped, answered, failed, missing int
	tries, retried, replayed, moved           int
	workers                                   map[string]int
	failures                                  map[string]int
	models                                    map[string][]string
	queued, took                              []int64
	wall                                      time.Duration
	problem                                   string
}

func summarize(items []batch.Item, skipped int, outcomes []batch.Outcome, wall time.Duration) *batchReport {
	r := &batchReport{total: len(items), skipped: skipped, workers: map[string]int{}, failures: map[string]int{}, wall: wall}
	seen := map[string]int{}
	for _, outcome := range outcomes {
		seen[outcome.CustomID]++
		r.tries += outcome.Tries
		if outcome.Tries > 1 {
			r.retried++
		}
		if !outcome.Succeeded() {
			r.failed++
			code := "unknown"
			if outcome.Error != nil {
				code = outcome.Error.Code
			} else if outcome.Response != nil {
				code = fmt.Sprint(outcome.Response.StatusCode)
			}
			r.failures[code]++
			continue
		}
		r.answered++
		if outcome.Response.Attempts > 1 {
			r.moved++
		}
		if outcome.Response.Replayed {
			r.replayed++
		}
		r.workers[cmp.Or(outcome.Response.Worker, "unnamed")]++
		r.queued = append(r.queued, outcome.Response.QueuedMS)
		r.took = append(r.took, outcome.DurationMS)
	}
	for id, count := range seen {
		if count != 1 {
			r.problem = fmt.Sprintf("request %s has %d outcomes in this run", id, count)
		}
	}
	if len(outcomes) != len(items)-skipped && r.problem == "" {
		r.problem = fmt.Sprintf("%d requests were sent but %d outcomes were recorded", len(items)-skipped, len(outcomes))
	}
	return r
}

// check confirms against the results file, read again from disk, that every
// request in the batch has one final answer.
func (r *batchReport) check(items []batch.Item, saved *batch.Saved) {
	answered := 0
	for _, item := range items {
		switch {
		case saved.Answered[item.CustomID]:
			answered++
		case !saved.Failed[item.CustomID]:
			r.missing++
		}
	}
	if r.missing > 0 && r.problem == "" {
		r.problem = fmt.Sprintf("%d requests have no line in the results", r.missing)
	}
	if answered != r.skipped+r.answered && r.problem == "" {
		r.problem = fmt.Sprintf("%d requests were answered but the results hold %d answers", r.skipped+r.answered, answered)
	}
	r.models = saved.Models
}

func (r *batchReport) String() string {
	var text strings.Builder
	fmt.Fprintf(&text, "%d requests: %d answered now, %d already answered earlier, %d without an answer.\n",
		r.total, r.answered, r.skipped, r.failed)
	if r.answered+r.failed > 0 {
		fmt.Fprintf(&text, "%d tries in all, %d requests needed more than one, %d answers came back from an earlier try.\n",
			r.tries, r.retried, r.replayed)
		fmt.Fprintf(&text, "Moved to another worker after one failed: %d.\n", r.moved)
	}
	if len(r.workers) > 0 {
		var parts []string
		for _, name := range slices.Sorted(maps.Keys(r.workers)) {
			parts = append(parts, fmt.Sprintf("%s %d", name, r.workers[name]))
		}
		fmt.Fprintf(&text, "Answered by: %s.\n", strings.Join(parts, ", "))
		fmt.Fprintf(&text, "Waiting for a worker: %s. Whole request: %s.\n", millisecondSpread(r.queued), millisecondSpread(r.took))
	}
	for _, code := range slices.Sorted(maps.Keys(r.failures)) {
		fmt.Fprintf(&text, "Failed with %s: %d.\n", code, r.failures[code])
	}
	for _, name := range slices.Sorted(maps.Keys(r.models)) {
		if files := r.models[name]; len(files) > 1 {
			fmt.Fprintf(&text, "Different files answered as %s, see model_sha256 in the results. Request a file by its sha256 to avoid that: %s.\n", name, strings.Join(files, ", "))
		}
	}
	fmt.Fprintf(&text, "Took %s.\n", r.wall.Round(100*time.Millisecond))
	if r.problem != "" {
		fmt.Fprintf(&text, "Accounting failed: %s.\n", r.problem)
	} else if r.failed == 0 && r.missing == 0 {
		fmt.Fprintf(&text, "Every request has exactly one answer.\n")
	}
	return text.String()
}

// millisecondSpread describes milliseconds by their median, 95th percentile and maximum.
func millisecondSpread(values []int64) string {
	if len(values) == 0 {
		return "none"
	}
	sorted := slices.Sorted(slices.Values(values))
	at := func(share float64) int64 { return sorted[min(int(share*float64(len(sorted))), len(sorted)-1)] }
	return fmt.Sprintf("median %d ms, 95%% %d ms, most %d ms", at(0.5), at(0.95), sorted[len(sorted)-1])
}
