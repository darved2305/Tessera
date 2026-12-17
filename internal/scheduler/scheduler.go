package scheduler

import (
	"cmp"
	"slices"
	"time"
)

type Policy string

const (
	FastestFinish Policy = "fastest_finish"
	LeastBusy     Policy = "least_busy"
)

type Work struct {
	PromptTokens     int
	OutputTokens     int
	MostOutputTokens int
	ForgottenTokens  float64
	Background       bool
}

type Worker struct {
	ID           string
	Slots        int
	Remaining    []time.Duration
	LastAssigned time.Time
	Profile      *Profile
	Cutoff       time.Duration
	Kept         int

	free     []time.Duration
	assigned int
	guessed  bool
}

type Choice struct {
	Worker *Worker
	Wait   time.Duration
	Finish time.Duration
	Cost   time.Duration

	slot       int
	background bool
}

func Prepare(workers []*Worker) {
	fallback, known := typicalSpeed(workers)
	for _, worker := range workers {
		_, measured := worker.Profile.At(1)
		worker.guessed = !measured
		if !measured && known {
			worker.Profile = NewProfile([]Speed{fallback})
		}
		worker.free = make([]time.Duration, worker.Slots)
		running := slices.Sorted(slices.Values(worker.Remaining))
		for i := range min(len(running), worker.Slots) {
			worker.free[i] = max(running[i], time.Millisecond)
		}
		slices.Sort(worker.free)
		worker.assigned = len(worker.Remaining)
	}
}

func Choose(policy Policy, workers []*Worker, work func(*Worker) (Work, bool)) (Choice, bool) {
	var best Choice
	for _, worker := range workers {
		if worker.Slots == 0 {
			continue
		}
		request, eligible := work(worker)
		if !eligible {
			continue
		}
		slot := worker.firstSlot(request)
		candidate := Choice{Worker: worker, Wait: worker.free[slot], slot: slot, background: request.Background}
		candidate.Finish = candidate.Wait + worker.serviceTime(request)
		candidate.Cost = candidate.Finish + worker.delayToOthers(request)
		if !worker.fitsCutoff(candidate.Wait, request) {
			continue
		}
		if best.Worker == nil || better(policy, candidate, best) {
			best = candidate
		}
	}
	return best, best.Worker != nil
}

func (c Choice) Commit() {
	c.Worker.free[c.slot] = max(c.Finish, time.Millisecond)
	slices.Sort(c.Worker.free)
	c.Worker.assigned++
	if !c.background && c.Worker.Kept > 0 {
		c.Worker.Kept--
	}
}

func (w *Worker) firstSlot(work Work) int {
	if !work.Background {
		return 0
	}
	return min(w.Kept, len(w.free)-1)
}

func (w *Worker) serviceTime(work Work) time.Duration {
	speed, known := w.Profile.At(min(w.assigned+1, w.Slots))
	if !known {
		return 0
	}
	return seconds(float64(work.PromptTokens)/speed.PromptPerSecond + float64(work.OutputTokens)/speed.GenerationPerSecond)
}

func (w *Worker) delayToOthers(work Work) time.Duration {
	alone, known := w.Profile.At(1)
	if !known {
		return 0
	}
	forgotten := seconds(work.ForgottenTokens / alone.PromptPerSecond)
	running := min(w.assigned, w.Slots-1)
	if running == 0 {
		return forgotten
	}
	before, _ := w.Profile.At(running)
	after, _ := w.Profile.At(running + 1)
	slower := max(before.GenerationPerSecond/after.GenerationPerSecond-1, 0)
	reading := time.Duration(running) * seconds(float64(work.PromptTokens)/alone.PromptPerSecond)
	var writing time.Duration
	for _, left := range w.Remaining[:min(len(w.Remaining), running)] {
		writing += time.Duration(slower * float64(left))
	}
	return forgotten + reading + writing
}

func (w *Worker) fitsCutoff(wait time.Duration, work Work) bool {
	if w.Cutoff == 0 {
		return true
	}
	speed, known := w.Profile.At(min(w.assigned+1, w.Slots))
	if !known || w.guessed || work.MostOutputTokens < 0 {
		return false
	}
	longest := max(work.MostOutputTokens, work.OutputTokens)
	needed := wait.Seconds() + float64(work.PromptTokens)/speed.PromptPerSecond + float64(longest)/speed.GenerationPerSecond
	return needed <= w.Cutoff.Seconds()
}

func better(policy Policy, a, b Choice) bool {
	free := func(c Choice) int {
		if c.Wait == 0 {
			return 0
		}
		return 1
	}
	load := cmp.Compare(a.Worker.assigned*b.Worker.Slots, b.Worker.assigned*a.Worker.Slots)
	order := cmp.Or(a.Worker.LastAssigned.Compare(b.Worker.LastAssigned), cmp.Compare(a.Worker.ID, b.Worker.ID))
	if policy == FastestFinish {
		return cmp.Or(cmp.Compare(a.Cost, b.Cost), cmp.Compare(free(a), free(b)), load, order) < 0
	}
	return cmp.Or(cmp.Compare(free(a), free(b)), load, order) < 0
}

func typicalSpeed(workers []*Worker) (Speed, bool) {
	var prompt, generation []float64
	for _, worker := range workers {
		if speed, known := worker.Profile.At(1); known {
			prompt = append(prompt, speed.PromptPerSecond)
			generation = append(generation, speed.GenerationPerSecond)
		}
	}
	if len(prompt) == 0 {
		return Speed{}, false
	}
	slices.Sort(prompt)
	slices.Sort(generation)
	return Speed{Concurrency: 1, PromptPerSecond: prompt[len(prompt)/2], GenerationPerSecond: generation[len(generation)/2]}, true
}

func seconds(value float64) time.Duration {
	return time.Duration(min(value, time.Hour.Seconds()) * float64(time.Second))
}

func (w *Worker) BusyFor(work Work) bool { return w.Slots == 0 || w.free[w.firstSlot(work)] > 0 }
