package main

import (
	"strings"
	"testing"
	"time"

	"github.com/darved2305/Tessera/internal/batch"
)

func TestReportComparesTheRunWithTheFile(t *testing.T) {
	items := []batch.Item{{CustomID: "a"}, {CustomID: "b"}, {CustomID: "c"}}
	answer := func(id string) batch.Outcome {
		return batch.Outcome{CustomID: id, Response: &batch.Response{StatusCode: 200}}
	}
	ids := func(ids ...string) map[string]bool {
		set := map[string]bool{}
		for _, id := range ids {
			set[id] = true
		}
		return set
	}
	for name, test := range map[string]struct {
		saved *batch.Saved
		want  string
	}{
		"all there":           {&batch.Saved{Answered: ids("a", "b", "c")}, "Every request has exactly one answer."},
		"one line lost":       {&batch.Saved{Answered: ids("a", "b")}, "Accounting failed: 1 requests have no line in the results."},
		"one answer lost":     {&batch.Saved{Answered: ids("a", "b"), Failed: ids("c")}, "Accounting failed: 3 requests were answered but the results hold 2 answers."},
		"one model file":      {&batch.Saved{Answered: ids("a", "b", "c"), Models: map[string][]string{"m": {"f1"}}}, "Every request has exactly one answer."},
		"two files, one name": {&batch.Saved{Answered: ids("a", "b", "c"), Models: map[string][]string{"m": {"f1", "f2"}}}, "Different files answered as m"},
	} {
		// One was answered by an earlier run, two by this one.
		report := summarize(items, 1, []batch.Outcome{answer("b"), answer("c")}, time.Second)
		report.check(items, test.saved)
		if text := report.String(); !strings.Contains(text, test.want) {
			t.Errorf("%s: want %q in\n%s", name, test.want, text)
		}
		if text := report.String(); len(test.saved.Models["m"]) < 2 && strings.Contains(text, "Different files") {
			t.Errorf("%s: warned about model files in\n%s", name, text)
		}
	}
}
