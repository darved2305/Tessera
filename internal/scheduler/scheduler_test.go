package scheduler

import (
	"math"
	"testing"
	"time"
)

func worker(id string, slots int, prompt, generation float64, remaining ...time.Duration) *Worker {
	return &Worker{ID: id, Slots: slots, Remaining: remaining,
		Profile: NewProfile([]Speed{{Concurrency: 1, PromptPerSecond: prompt, GenerationPerSecond: generation}})}
}

func choose(t *testing.T, policy Policy, work Work, workers ...*Worker) Choice {
	t.Helper()
	Prepare(workers)
	choice, found := Choose(policy, workers, func(*Worker) (Work, bool) { return work, true })
	if !found {
		t.Fatal("no worker was chosen")
	}
	return choice
}

func TestFastestFinish(t *testing.T) {
	long := Work{PromptTokens: 2000, OutputTokens: 80}
	for name, test := range map[string]struct {
		work    Work
		workers []*Worker
		want    string
		wait    bool
	}{
		"fast worker wins when both are free":        {long, []*Worker{worker("slow", 1, 400, 20), worker("fast", 1, 2000, 80)}, "fast", false},
		"slow free worker beats a long queue":        {long, []*Worker{worker("slow", 1, 400, 20), worker("fast", 1, 2000, 80, 30*time.Second)}, "slow", false},
		"short wait for the fast worker is worth it": {long, []*Worker{worker("slow", 1, 400, 20), worker("fast", 1, 2000, 80, time.Second)}, "fast", true},
		"prompt speed decides long prompts":          {Work{PromptTokens: 10000, OutputTokens: 1}, []*Worker{worker("reader", 1, 5000, 10), worker("writer", 1, 500, 100)}, "reader", false},
		"generation speed decides long answers":      {Work{PromptTokens: 10, OutputTokens: 1000}, []*Worker{worker("reader", 1, 5000, 10), worker("writer", 1, 500, 100)}, "writer", false},
		"equal workers share by load":                {long, []*Worker{worker("a", 4, 400, 20, time.Second), worker("b", 4, 400, 20)}, "b", false},
	} {
		t.Run(name, func(t *testing.T) {
			choice := choose(t, FastestFinish, test.work, test.workers...)
			if choice.Worker.ID != test.want || (choice.Wait > 0) != test.wait {
				t.Fatalf("chose %s after waiting %v", choice.Worker.ID, choice.Wait)
			}
		})
	}
}

func TestBurstIsSplitBySpeed(t *testing.T) {
	workers := []*Worker{worker("fast", 16, 4000, 80), worker("slow", 16, 1000, 20)}
	Prepare(workers)
	counts := map[string]int{}
	for range 20 {
		choice, _ := Choose(FastestFinish, workers, func(*Worker) (Work, bool) { return Work{PromptTokens: 100, OutputTokens: 100}, true })
		choice.Commit()
		counts[choice.Worker.ID]++
	}
	if counts["fast"] < 16 {
		t.Fatalf("a burst was split %v between workers with a 4 to 1 speed ratio", counts)
	}
}

func TestLeastBusyIgnoresSpeed(t *testing.T) {
	now := time.Now()
	slow, fast := worker("slow", 2, 10, 1), worker("fast", 2, 1000, 100, time.Second)
	if choice := choose(t, LeastBusy, Work{PromptTokens: 100, OutputTokens: 100}, slow, fast); choice.Worker.ID != "slow" {
		t.Fatalf("chose %s", choice.Worker.ID)
	}
	recent, rested := worker("a", 1, 10, 10), worker("b", 1, 10, 10)
	recent.LastAssigned, rested.LastAssigned = now, now.Add(-time.Minute)
	if choice := choose(t, LeastBusy, Work{PromptTokens: 1, OutputTokens: 1}, recent, rested); choice.Worker.ID != "b" {
		t.Fatalf("chose %s", choice.Worker.ID)
	}
}

func TestUnmeasuredWorkerIsAssumedTypical(t *testing.T) {
	unknown := &Worker{ID: "new", Slots: 1, Profile: NewProfile(nil)}
	if choice := choose(t, FastestFinish, Work{PromptTokens: 100, OutputTokens: 100}, worker("busy", 1, 100, 10, time.Minute), unknown); choice.Worker.ID != "new" || choice.Finish != 11*time.Second {
		t.Fatalf("chose %s finishing after %v", choice.Worker.ID, choice.Finish)
	}
}

func TestNoEligibleWorker(t *testing.T) {
	workers := []*Worker{worker("a", 0, 1, 1), worker("b", 1, 1, 1)}
	Prepare(workers)
	if _, found := Choose(FastestFinish, workers, func(w *Worker) (Work, bool) { return Work{}, w.ID == "a" }); found {
		t.Fatal("a worker without slots was chosen")
	}
}

func TestProfileLearnsAndInterpolates(t *testing.T) {
	p := NewProfile([]Speed{{1, 1000, 100}, {5, 200, 20}, {0, 9, 9}, {999, 9, 9}})
	if speed, known := p.At(3); !known || speed.GenerationPerSecond != 60 || speed.PromptPerSecond != 600 {
		t.Fatalf("got %+v between measurements", speed)
	}
	if speed, _ := p.At(50); speed.GenerationPerSecond != 20 {
		t.Fatalf("got %+v beyond the last measurement", speed)
	}
	for range 60 {
		p.Observe(1, 500, time.Second, 51, time.Second, 20)
	}
	if speed, _ := p.At(1); math.Abs(speed.GenerationPerSecond-50) > 1 || math.Abs(speed.PromptPerSecond-500) > 5 {
		t.Fatalf("a slower machine is still believed to run at %+v", speed)
	}
	before, _ := p.At(1)
	p.Observe(1, 1, time.Second, 1, time.Second, 20)
	p.Observe(1, 500, 0, 500, 0, 20)
	if after, _ := p.At(1); after != before {
		t.Fatalf("tiny or untimed samples changed the profile to %+v", after)
	}
}

func TestShortPromptsDoNotHideTheRealSpeed(t *testing.T) {
	p := NewProfile([]Speed{{1, 1400, 50}})
	for range 20 {
		p.Observe(1, 2000, 1430*time.Millisecond, 100, 2*time.Second, 20)
		p.Observe(1, 20, 80*time.Millisecond, 100, 2*time.Second, 20)
	}
	if speed, _ := p.At(1); speed.PromptPerSecond < 1300 {
		t.Fatalf("follow-up questions lowered the learned reading speed to %v", speed.PromptPerSecond)
	}
	if measured := p.Measured(); len(measured) != 1 || measured[0].Concurrency != 1 {
		t.Fatalf("got %+v", measured)
	}
}

func TestCutoffKeepsWorkThatCannotFinish(t *testing.T) {
	work := Work{PromptTokens: 100, OutputTokens: 20, MostOutputTokens: 100}
	for name, test := range map[string]struct {
		cutoff time.Duration
		wait   []time.Duration
		fits   bool
	}{
		"no cutoff":           {0, nil, true},
		"longest answer fits": {10200 * time.Millisecond, nil, true},
		"expected answer fits but longest does not": {5 * time.Second, nil, false},
		"queue pushes it past the cutoff":           {12 * time.Second, []time.Duration{3 * time.Second}, false},
		"exactly at the cutoff":                     {10100 * time.Millisecond, nil, true},
	} {
		t.Run(name, func(t *testing.T) {
			w := worker("lent", 1, 1000, 10, test.wait...)
			w.Cutoff = test.cutoff
			Prepare([]*Worker{w})
			_, found := Choose(FastestFinish, []*Worker{w}, func(*Worker) (Work, bool) { return work, true })
			if found != test.fits {
				t.Fatalf("chosen %v, want %v", found, test.fits)
			}
		})
	}
}

func TestCutoffSendsWorkToAWorkerThatStays(t *testing.T) {
	leaving := worker("leaving", 1, 4000, 100)
	leaving.Cutoff = time.Second
	staying := worker("staying", 1, 400, 10)
	for _, policy := range []Policy{FastestFinish, LeastBusy} {
		choice := choose(t, policy, Work{PromptTokens: 100, OutputTokens: 50, MostOutputTokens: 500}, leaving, staying)
		if choice.Worker.ID != "staying" {
			t.Fatalf("%s sent work past the owner's cutoff to %s", policy, choice.Worker.ID)
		}
	}
}

func TestGuessedSpeedDoesNotPromiseACutoff(t *testing.T) {
	measured := worker("measured", 1, 1000, 100)
	unmeasured := &Worker{ID: "unmeasured", Slots: 1, Profile: NewProfile(nil), Cutoff: time.Hour}
	Prepare([]*Worker{measured, unmeasured})
	_, found := Choose(FastestFinish, []*Worker{unmeasured}, func(*Worker) (Work, bool) { return Work{PromptTokens: 1, OutputTokens: 1}, true })
	if found {
		t.Fatal("a worker with a borrowed speed estimate took work that must end before its cutoff")
	}
}

func TestUnboundedAnswerNeverPromisesACutoff(t *testing.T) {
	w := worker("lent", 1, 1000, 1000)
	w.Cutoff = 24 * time.Hour
	Prepare([]*Worker{w})
	if _, found := Choose(FastestFinish, []*Worker{w}, func(*Worker) (Work, bool) {
		return Work{PromptTokens: 1, OutputTokens: 1, MostOutputTokens: -1}, true
	}); found {
		t.Fatal("an answer without any length limit was promised to end before the cutoff")
	}
}

func TestCutoffIsNotHiddenByTheEstimateCap(t *testing.T) {
	w := worker("lent", 1, 1000, 1)
	w.Cutoff = 90 * time.Minute
	Prepare([]*Worker{w})
	if _, found := Choose(FastestFinish, []*Worker{w}, func(*Worker) (Work, bool) {
		return Work{PromptTokens: 1, OutputTokens: 1, MostOutputTokens: 7200}, true
	}); found {
		t.Fatal("a two hour answer was placed on a worker leaving in 90 minutes")
	}
}

func TestDelayToOthersDecides(t *testing.T) {
	shared := func(id string, remaining ...time.Duration) *Worker {
		return &Worker{ID: id, Slots: 4, Remaining: remaining, Profile: NewProfile([]Speed{
			{Concurrency: 1, PromptPerSecond: 1000, GenerationPerSecond: 40}, {Concurrency: 4, PromptPerSecond: 1000, GenerationPerSecond: 40}})}
	}
	long := Work{PromptTokens: 2000, OutputTokens: 40}
	if choice := choose(t, FastestFinish, long, shared("busy", 9*time.Second, 9*time.Second), shared("idle")); choice.Worker.ID != "idle" || choice.Cost != 3*time.Second {
		t.Fatalf("chose %s at a cost of %v", choice.Worker.ID, choice.Cost)
	}
	choice := choose(t, FastestFinish, long, shared("busy", 9*time.Second, 9*time.Second))
	if choice.Finish != 3*time.Second || choice.Cost != 7*time.Second {
		t.Fatalf("reading 2 s of prompt beside two answers finishes in %v and costs %v", choice.Finish, choice.Cost)
	}
	slower := shared("slower", 10*time.Second)
	slower.Profile = NewProfile([]Speed{{Concurrency: 1, PromptPerSecond: 1000, GenerationPerSecond: 40}, {Concurrency: 2, PromptPerSecond: 1000, GenerationPerSecond: 20}})
	if choice := choose(t, FastestFinish, Work{PromptTokens: 0, OutputTokens: 20}, slower); choice.Finish != time.Second || choice.Cost != 11*time.Second {
		t.Fatalf("halving another answer's speed finishes in %v and costs %v", choice.Finish, choice.Cost)
	}
	workers := []*Worker{shared("a"), shared("b")}
	Prepare(workers)
	if choice, _ := Choose(FastestFinish, workers, func(w *Worker) (Work, bool) {
		work := long
		if w.ID == "a" {
			work.ForgottenTokens = 500
		}
		return work, true
	}); choice.Worker.ID != "b" {
		t.Fatal("a conversation was pushed out although an equal worker had room")
	}
}

func TestBackgroundWorkBooksAWorkSlot(t *testing.T) {
	w := worker("a", 3, 1000, 10, 2*time.Second, 5*time.Second)
	w.Kept = 1
	Prepare([]*Worker{w})
	all := []*Worker{w}
	pick := func(work Work) Choice {
		choice, found := Choose(FastestFinish, all, func(*Worker) (Work, bool) { return work, true })
		if !found {
			t.Fatal("no worker was chosen")
		}
		return choice
	}
	background := pick(Work{OutputTokens: 10, Background: true})
	if background.Wait != 2*time.Second {
		t.Fatalf("background work waits %v, want the 2 s until a work slot frees", background.Wait)
	}
	background.Commit()
	if conversation := pick(Work{OutputTokens: 10}); conversation.Wait != 0 {
		t.Fatalf("a conversation waits %v after background work was booked, want the idle rest slot", conversation.Wait)
	}
}

func TestConversationInARestSlotLeavesFewerKept(t *testing.T) {
	w := worker("a", 2, 1000, 10, 3*time.Second)
	w.Kept = 1
	Prepare([]*Worker{w})
	all := []*Worker{w}
	pick := func(work Work) Choice {
		choice, _ := Choose(FastestFinish, all, func(*Worker) (Work, bool) { return work, true })
		return choice
	}
	pick(Work{OutputTokens: 100}).Commit()
	if background := pick(Work{OutputTokens: 10, Background: true}); background.Wait != 3*time.Second {
		t.Fatalf("background work waits %v, want the 3 s until its own slot frees", background.Wait)
	}
}
