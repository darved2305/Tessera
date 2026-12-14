package worker

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
	"github.com/darved2305/Tessera/internal/coordinator"
	"github.com/darved2305/Tessera/internal/engine"
	"github.com/darved2305/Tessera/internal/prefix"
	"github.com/darved2305/Tessera/internal/scheduler"
)

type cachingRunner struct {
	Simulation
	mu     sync.Mutex
	slots  int
	cached [][]prefix.Boundary
}

func (r *cachingRunner) Keys() []prefix.Key {
	r.mu.Lock()
	defer r.mu.Unlock()
	var keys []prefix.Key
	for _, known := range r.cached {
		for _, boundary := range known {
			keys = append(keys, boundary.Key)
		}
	}
	return keys
}

func (r *cachingRunner) Chat(ctx context.Context, request engine.ChatRequest, emit func(string) error) (engine.Result, error) {
	var chain prefix.Chain
	var boundaries []prefix.Boundary
	words, reused := 0, 0
	r.mu.Lock()
	for _, message := range request.Messages {
		boundaries = append(boundaries, chain.Add(message.Role, message.Content))
		words += len(strings.Fields(message.Content))
		last := boundaries[len(boundaries)-1].Key
		for i, known := range r.cached {
			if known[len(known)-1].Key == last {
				reused = words
				r.cached = slices.Delete(r.cached, i, i+1)
				break
			}
		}
	}
	if len(r.cached) >= r.slots {
		r.cached = r.cached[1:]
	}
	r.mu.Unlock()
	request.Messages = []engine.Message{{Content: strings.Repeat("w ", words-reused)}}
	var answer strings.Builder
	result, err := r.Simulation.Chat(ctx, request, func(piece string) error {
		answer.WriteString(piece)
		return emit(piece)
	})
	result.Timings.CachedPromptTokens = reused
	r.mu.Lock()
	r.cached = append(r.cached, append(boundaries, chain.Add("assistant", answer.String())))
	r.mu.Unlock()
	return result, err
}

type fleetResult struct {
	makespan, mean, median, slowest time.Duration
}

const fleetRuns = 25

func averageFleet(t *testing.T, policy scheduler.Policy, conversations, turns, promptWords int) fleetResult {
	t.Helper()
	var sum fleetResult
	for seed := range uint64(fleetRuns) {
		run := runFleet(t, policy, seed, conversations, turns, promptWords)
		sum.makespan += run.makespan / fleetRuns
		sum.mean += run.mean / fleetRuns
		sum.median += run.median / fleetRuns
		sum.slowest += run.slowest / fleetRuns
	}
	return sum
}

func runFleet(t *testing.T, policy scheduler.Policy, seed uint64, conversations, turns, promptWords int) fleetResult {
	t.Helper()
	var result fleetResult
	synctest.Test(t, func(t *testing.T) {
		var wire network
		c := startClusterWith(t, &wire, policy, 30*time.Second)
		defer c.stop()
		var workers []*testWorker
		for _, machine := range []struct {
			id    string
			speed Simulation
		}{{"fast", Simulation{2000, 80}}, {"medium", Simulation{1000, 45}}, {"slow", Simulation{250, 12}}} {
			id, speed := machine.id, machine.speed
			runner := &cachingRunner{Simulation: speed, slots: 2}
			measured, err := Calibration{MaxPromptWords: 200, MaxOutputTokens: 24, Target: time.Hour, Timeout: time.Hour}.run(t.Context(), speed, id, 2)
			if err != nil {
				t.Fatal(err)
			}
			workers = append(workers, startWorker(t, &wire, id, "1", running(runner, 2), func(l *link) {
				l.board.update(func(status *tesserav1.WorkerStatus) {
					status.Speeds = measured.Speeds
					status.Models[0].TokensPerByte = measured.TokensPerByte
				})
			}))
			c.expect(t, id, connected)
		}
		random := rand.New(rand.NewPCG(seed, 7))
		var mu sync.Mutex
		var latencies []time.Duration
		var clients sync.WaitGroup
		started := time.Now()
		for client := range conversations {
			tokens := uint32(20 + random.IntN(100))
			clients.Go(func() {
				messages := []*tesserav1.ChatMessage{{Role: "user", Content: strings.Repeat(fmt.Sprintf("c%d ", client), promptWords)}}
				for range turns {
					asked := time.Now()
					answer, err := c.coordinator.Generate(t.Context(), coordinator.Request{Model: "model", Messages: messages, MaxTokens: tokens}, nil)
					if err != nil {
						t.Error(err)
						return
					}
					mu.Lock()
					latencies = append(latencies, time.Since(asked))
					mu.Unlock()
					messages = append(messages, &tesserav1.ChatMessage{Role: "assistant", Content: answer.Text}, &tesserav1.ChatMessage{Role: "user", Content: "and then? "})
					time.Sleep(2 * time.Second)
				}
			})
		}
		clients.Wait()
		slices.Sort(latencies)
		total := time.Duration(0)
		for _, latency := range latencies {
			total += latency
		}
		result = fleetResult{time.Since(started), total / time.Duration(len(latencies)), latencies[len(latencies)/2], latencies[len(latencies)-1]}
		for _, w := range workers {
			w.leave(t)
		}
	})
	return result
}

func TestFastestFinishBeatsLeastBusyOnMixedHardware(t *testing.T) {
	for name, test := range map[string]struct {
		conversations, turns, promptWords int
		maxMakespan, maxMean              float64
	}{
		"burst":         {40, 1, 200, 0.95, 1},
		"conversations": {5, 6, 2000, 0.7, 0.8},
		"light load":    {2, 5, 500, 0.7, 0.8},
	} {
		t.Run(name, func(t *testing.T) {
			baseline := averageFleet(t, scheduler.LeastBusy, test.conversations, test.turns, test.promptWords)
			finish := averageFleet(t, scheduler.FastestFinish, test.conversations, test.turns, test.promptWords)
			t.Logf("simulated: least busy %+v, fastest finish %+v", baseline, finish)
			if float64(finish.makespan) > test.maxMakespan*float64(baseline.makespan) || float64(finish.mean) > test.maxMean*float64(baseline.mean) || finish.slowest > baseline.slowest {
				t.Fatalf("fastest finish took %+v, least busy took %+v", finish, baseline)
			}
		})
	}
}
