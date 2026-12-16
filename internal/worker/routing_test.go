package worker

import (
	"context"
	"fmt"
	"log/slog"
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
	"github.com/darved2305/Tessera/internal/memory"
	"github.com/darved2305/Tessera/internal/replay"
	"github.com/darved2305/Tessera/internal/scheduler"
)

type pretendEngine struct{ *replay.Engine }

func (p pretendEngine) Chat(ctx context.Context, request engine.ChatRequest, emit func(string) error) (engine.Result, error) {
	var messages []replay.Message
	for _, message := range request.Messages {
		messages = append(messages, replay.Message{Role: message.Role, Content: message.Content})
	}
	work, err := p.Answer(ctx, messages, request.MaxTokens, request.Slot, emit)
	read := work.Prompt - work.Cached
	return engine.Result{FinishReason: "length", Timings: engine.Timings{
		CachedPromptTokens: work.Cached, ProcessedPromptTokens: read, GeneratedTokens: work.Output,
		PromptMS: work.PromptTime.Seconds() * 1000, GenerationMS: work.GenerationTime.Seconds() * 1000,
		PromptPerSecond: float64(read) / max(work.PromptTime.Seconds(), 1e-9), GenerationPerSecond: float64(work.Output) / max(work.GenerationTime.Seconds(), 1e-9),
	}}, err
}

func (pretendEngine) Forward(context.Context, engine.ForwardRequest, func(engine.ForwardEvent) error) (engine.Result, error) {
	return engine.Result{}, fmt.Errorf("not supported")
}
func (pretendEngine) SaveSlot(context.Context, int, string) error    { return nil }
func (pretendEngine) RestoreSlot(context.Context, int, string) error { return nil }
func (pretendEngine) MatchingTokens(context.Context, map[string]any, map[string]any) (int, error) {
	return 0, nil
}

type routed struct {
	first, total time.Duration
	worst        time.Duration
	reused       float64
}

func replayFleet(t *testing.T, sticky bool, speeds []replay.Speed, turns []replay.Turn) routed {
	t.Helper()
	var result routed
	synctest.Test(t, func(t *testing.T) {
		engines := make([]*replay.Engine, len(speeds))
		for i, speed := range speeds {
			var err error
			if engines[i], err = replay.NewEngine(speed, "model", ""); err != nil {
				t.Fatal(err)
			}
			go engines[i].Run(t.Context())
		}
		ask := stickySessions(engines)
		stop := func() {}
		if !sticky {
			ask, stop = throughCoordinator(t, engines, speeds)
		}
		var mu sync.Mutex
		var clients sync.WaitGroup
		prompt, cached := 0, 0
		started := time.Now()
		sessions := map[string][]replay.Turn{}
		for _, turn := range turns {
			sessions[turn.Session] = append(sessions[turn.Session], turn)
		}
		for _, session := range sessions {
			clients.Go(func() {
				time.Sleep(time.Duration(session[0].AtMS)*time.Millisecond - time.Since(started))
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
					if err != nil || work.Prompt == 0 {
						t.Errorf("%s: %v", turn.ID, err)
					}
					result.worst = max(result.worst, first)
					result.first += first / time.Duration(len(turns))
					result.total += time.Since(asked) / time.Duration(len(turns))
					prompt += work.Prompt
					cached += work.Cached
					mu.Unlock()
				}
			})
		}
		clients.Wait()
		result.reused = float64(cached) / float64(prompt)
		stop()
	})
	return result
}

const background = "background "

type asker func(turn replay.Turn, emit func(string) error) (replay.Work, error)

func stickySessions(engines []*replay.Engine) asker {
	var mu sync.Mutex
	home, busy := map[string]int{}, make([]int, len(engines))
	return func(turn replay.Turn, emit func(string) error) (replay.Work, error) {
		mu.Lock()
		chosen, known := home[turn.Session]
		if !known {
			for i := range busy {
				if busy[i] < busy[chosen] {
					chosen = i
				}
			}
			home[turn.Session] = chosen
		}
		busy[chosen]++
		mu.Unlock()
		defer func() {
			mu.Lock()
			busy[chosen]--
			mu.Unlock()
		}()
		return engines[chosen].Answer(context.Background(), turn.Messages, turn.MaxTokens, nil, emit)
	}
}

func throughCoordinator(t *testing.T, engines []*replay.Engine, speeds []replay.Speed) (asker, func()) {
	t.Helper()
	var wire network
	c := startClusterWith(t, &wire, scheduler.FastestFinish, time.Hour)
	var workers []*testWorker
	for i, e := range engines {
		runner := pretendEngine{e}
		id := fmt.Sprint("pc", i+1)
		measured, err := Calibration{MaxPromptWords: 200, MaxOutputTokens: 24, Target: time.Second, Timeout: time.Minute}.run(t.Context(), runner, id, speeds[i].Slots)
		if err != nil {
			t.Fatal(err)
		}
		kept, err := memory.Open(runner, speeds[i].Slots, speeds[i].PromptRate, memory.Config{}, slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatal(err)
		}
		workers = append(workers, startWorker(t, &wire, id, "1", running(kept, speeds[i].Slots), func(l *link) {
			l.work.trust(measured.Speeds, 20)
			l.board.update(func(status *tesserav1.WorkerStatus) {
				status.Speeds = measured.Speeds
				status.Models[0].TokensPerByte = measured.TokensPerByte
			})
		}))
		c.expect(t, id, connected)
	}
	ask := func(turn replay.Turn, emit func(string) error) (replay.Work, error) {
		request := coordinator.Request{Model: "model", MaxTokens: uint32(turn.MaxTokens), Stream: true, Background: strings.HasPrefix(turn.Session, background)}
		for _, message := range turn.Messages {
			request.Messages = append(request.Messages, &tesserav1.ChatMessage{Role: message.Role, Content: message.Content})
		}
		answer, err := c.coordinator.Generate(t.Context(), request, func(_ string, _ int, output *tesserav1.Output) error { return emit(strings.TrimSpace(output.Text)) })
		return replay.Work{Prompt: int(answer.Finished.GetPromptTokens()), Cached: int(answer.Finished.GetCachedPromptTokens())}, err
	}
	return ask, func() {
		for _, w := range workers {
			w.leave(t)
		}
		c.stop()
	}
}

func TestRoutingBeatsStickySessionsOnMixedFleets(t *testing.T) {
	const fleets = 30
	random := rand.New(rand.NewPCG(90210, 4))
	between := func(low, high float64) float64 { return low + random.Float64()*(high-low) }
	var ratios []float64
	for number := range fleets {
		var speeds []replay.Speed
		slots := 0
		for range 1 + random.IntN(6) {
			power := between(0.3, 3)
			output := 35 * power * between(0.7, 1.3)
			speed := replay.Speed{Slots: 1 + random.IntN(6), Context: 60_000, PromptRate: 1200 * power * between(0.6, 1.6),
				OutputRate: output, SharedOutputRate: output * between(0.4, 1), Batch: 2048}
			speeds = append(speeds, speed)
			slots += speed.Slots
		}
		shape := replay.Shape{Sessions: 10 + random.IntN(30), Turns: 1 + random.IntN(10), Pause: time.Duration(between(200, 12_000)) * time.Millisecond,
			Every: time.Duration(between(1, 40)/float64(slots)*1000) * time.Millisecond, SystemWords: int(between(20, 5000)), TurnWords: int(between(20, 600)), Tokens: int(between(10, 300))}
		turns, err := replay.Generate(shape, uint64(7000+number))
		if err != nil {
			t.Fatal(err)
		}
		ours, theirs := replayFleet(t, false, speeds, turns), replayFleet(t, true, speeds, turns)
		ratio := ours.total.Seconds() / theirs.total.Seconds()
		ratios = append(ratios, ratio)
		t.Logf("%d computers, %d slots, %+v: total %+.0f%%, first text %v against %v, reused %.0f%% against %.0f%%", len(speeds), slots, shape,
			100*(ratio-1), ours.first.Round(time.Millisecond), theirs.first.Round(time.Millisecond), 100*ours.reused, 100*theirs.reused)
	}
	slices.Sort(ratios)
	lost := 0
	for _, ratio := range ratios {
		if ratio > 1.05 {
			lost++
		}
	}
	if middle := ratios[fleets/2]; middle > 0.9 || lost > fleets/10 || ratios[fleets-1] > 1.25 {
		t.Fatalf("the median answer took %.2f times as long as with sticky sessions, %d of %d fleets were more than 5%% slower, the worst %.2f times", middle, lost, fleets, ratios[fleets-1])
	}
}
