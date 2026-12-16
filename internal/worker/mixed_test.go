package worker

import (
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/darved2305/Tessera/internal/replay"
)

type mixedResult struct {
	firsts []time.Duration
	reused float64
	batch  int
	took   time.Duration
}

func (r mixedResult) at(share float64) time.Duration {
	return r.firsts[min(int(share*float64(len(r.firsts))), len(r.firsts)-1)]
}

func replayMixed(t *testing.T, speeds []replay.Speed, shape replay.Shape, seed uint64, items int, inBackground bool) mixedResult {
	t.Helper()
	var result mixedResult
	turns, err := replay.Generate(shape, seed)
	if err != nil {
		t.Fatal(err)
	}
	alone, err := replay.Generate(replay.Shape{Sessions: 5000, Turns: 1, SystemWords: 600, TurnWords: 200, Tokens: 100}, seed+1)
	if err != nil {
		t.Fatal(err)
	}
	if inBackground {
		for i := range alone {
			alone[i].Session = background + alone[i].Session
		}
	}
	synctest.Test(t, func(t *testing.T) {
		engines := make([]*replay.Engine, len(speeds))
		for i, speed := range speeds {
			if engines[i], err = replay.NewEngine(speed, "model", ""); err != nil {
				t.Fatal(err)
			}
			go engines[i].Run(t.Context())
		}
		ask, stop := throughCoordinator(t, engines, speeds)
		var mu sync.Mutex
		var clients, batch sync.WaitGroup
		done := make(chan struct{})
		prompt, cached := 0, 0
		sessions := map[string][]replay.Turn{}
		for _, turn := range turns {
			sessions[turn.Session] = append(sessions[turn.Session], turn)
		}
		began := time.Now()
		for _, session := range sessions {
			clients.Go(func() {
				time.Sleep(time.Duration(session[0].AtMS) * time.Millisecond)
				for _, turn := range session {
					time.Sleep(time.Duration(turn.PauseMS) * time.Millisecond)
					asked := time.Now()
					var first time.Duration
					work, err := ask(turn, func(text string) error {
						if first == 0 && text != "" {
							first = time.Since(asked)
						}
						return nil
					})
					mu.Lock()
					if err != nil {
						t.Errorf("%s: %v", turn.ID, err)
					}
					if turn.PauseMS > 0 {
						result.firsts = append(result.firsts, first)
						prompt += work.Prompt
						cached += work.Cached
					}
					mu.Unlock()
				}
			})
		}
		for lane := range items {
			batch.Go(func() {
				for i := lane; ; i += items {
					select {
					case <-done:
						return
					default:
					}
					if _, err := ask(alone[i], func(string) error { return nil }); err != nil {
						t.Error(err)
						return
					}
					select {
					case <-done:
					default:
						mu.Lock()
						result.batch++
						mu.Unlock()
					}
				}
			})
		}
		clients.Wait()
		result.took = time.Since(began)
		close(done)
		batch.Wait()
		result.reused = float64(cached) / float64(max(prompt, 1))
		stop()
	})
	slices.Sort(result.firsts)
	return result
}

func TestBatchWorkLeavesConversationsWarm(t *testing.T) {
	speed := replay.Speed{Slots: 4, Context: 100_000, PromptRate: 1200, OutputRate: 40, SharedOutputRate: 35, Batch: 2048}
	shape := replay.Shape{Sessions: 2, Turns: 12, Every: 2 * time.Second, Pause: 8 * time.Second, SystemWords: 4000, TurnWords: 300, Tokens: 100}
	var kept, plain mixedResult
	traces := 0.0
	for seed := uint64(500); seed < 506; seed++ {
		for all, background := range map[*mixedResult]bool{&plain: false, &kept: true} {
			r := replayMixed(t, []replay.Speed{speed}, shape, seed, speed.Slots, background)
			all.firsts = append(all.firsts, r.firsts...)
			all.reused, all.batch, all.took = all.reused+r.reused, all.batch+r.batch, all.took+r.took
		}
		traces++
	}
	slices.Sort(kept.firsts)
	slices.Sort(plain.firsts)
	rate := func(r mixedResult) float64 { return float64(r.batch) / r.took.Seconds() }
	t.Logf("first text %v against %v at the median, %v against %v at p95, reused %.0f%% against %.0f%%, batch %.2f against %.2f a second",
		kept.at(0.5), plain.at(0.5), kept.at(0.95), plain.at(0.95), 100*kept.reused/traces, 100*plain.reused/traces, rate(kept), rate(plain))
	if kept.at(0.5) > plain.at(0.5)/4 || kept.at(0.95) > plain.at(0.95)*9/10 || kept.reused/traces < 0.75 {
		t.Error("background work still pushes conversations out")
	}
	if rate(kept) < 0.9*rate(plain) {
		t.Error("the batch became slower although slots were free")
	}
}
