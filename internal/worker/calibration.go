package worker

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
	"github.com/darved2305/Tessera/internal/engine"
)

const (
	probeWords  = 8
	probeTokens = 4
	resultFile  = "calibration.json"
)

type Calibration struct {
	Directory       string
	MaxPromptWords  int
	MaxOutputTokens int
	Target          time.Duration
	Timeout         time.Duration
	LearningWindow  int
}

type measurement struct {
	Identity      string             `json:"identity"`
	Speeds        []*tesserav1.Speed `json:"speeds"`
	TokensPerByte float64            `json:"tokens_per_byte"`
}

func (c Calibration) run(ctx context.Context, runner chatRunner, identity string, slots int) (measurement, error) {
	identity = fmt.Sprintf("%s with %d slots", identity, slots)
	if saved, found := c.load(identity); found {
		return saved, nil
	}
	limited, cancel := context.WithTimeout(ctx, c.Timeout)
	defer cancel()
	measured, err := c.measureLevels(limited, runner, slots)
	if err != nil && limited.Err() != nil && ctx.Err() == nil {
		return measured, nil
	}
	if err != nil {
		return measurement{}, err
	}
	measured.Identity = identity
	return measured, c.save(measured)
}

func (c Calibration) measureLevels(ctx context.Context, runner chatRunner, slots int) (measurement, error) {
	var measured measurement
	probe, _, err := measureSpeed(ctx, runner, 1, probeWords, probeTokens)
	if err != nil {
		return measured, fmt.Errorf("probe speed: %w", err)
	}
	levels := []int{1}
	if slots > 1 {
		levels = append(levels, slots)
	}
	share := c.Target.Seconds() / float64(2*len(levels))
	for _, concurrency := range levels {
		words := min(max(int(probe.PromptTokensPerSecond*share), probeWords), c.MaxPromptWords)
		tokens := min(max(int(probe.GenerationTokensPerSecond*share), probeTokens), c.MaxOutputTokens)
		speed, tokensPerByte, err := measureSpeed(ctx, runner, concurrency, words, tokens)
		if err != nil {
			return measured, fmt.Errorf("measure speed with %d requests: %w", concurrency, err)
		}
		measured.Speeds = append(measured.Speeds, speed)
		measured.TokensPerByte = tokensPerByte
	}
	return measured, nil
}

func (c Calibration) load(identity string) (measurement, bool) {
	var saved measurement
	if c.Directory == "" {
		return saved, false
	}
	content, err := os.ReadFile(filepath.Join(c.Directory, resultFile))
	if err != nil || json.Unmarshal(content, &saved) != nil {
		return measurement{}, false
	}
	usable := saved.Identity == identity && len(saved.Speeds) > 0 && saved.TokensPerByte > 0 &&
		!slices.ContainsFunc(saved.Speeds, func(speed *tesserav1.Speed) bool {
			return speed == nil || speed.PromptTokensPerSecond <= 0 || speed.GenerationTokensPerSecond <= 0
		})
	return saved, usable
}

func (c Calibration) save(measured measurement) error {
	if c.Directory == "" {
		return nil
	}
	content, err := json.Marshal(measured)
	if err != nil {
		return fmt.Errorf("encode measured speed: %w", err)
	}
	if err := os.MkdirAll(c.Directory, 0o700); err != nil {
		return fmt.Errorf("create worker state directory: %w", err)
	}
	temporary := filepath.Join(c.Directory, resultFile+".new")
	if err := os.WriteFile(temporary, content, 0o600); err != nil {
		return fmt.Errorf("save measured speed: %w", err)
	}
	if err := os.Rename(temporary, filepath.Join(c.Directory, resultFile)); err != nil {
		return fmt.Errorf("save measured speed: %w", err)
	}
	return nil
}

func measureSpeed(ctx context.Context, runner chatRunner, concurrency, words, tokens int) (*tesserav1.Speed, float64, error) {
	prompt := make([]float64, concurrency)
	generation := make([]float64, concurrency)
	density := make([]float64, concurrency)
	failures := make([]error, concurrency)
	var group sync.WaitGroup
	for i := range concurrency {
		group.Go(func() {
			content := rand.Text() + strings.Repeat(" measure", words) + " Count upwards from one."
			result, err := runner.Chat(ctx, engine.ChatRequest{
				Messages:  []engine.Message{{Role: "user", Content: content}},
				MaxTokens: tokens,
			}, func(string) error { return nil })
			timings := result.Timings
			prompt[i], generation[i], failures[i] = timings.PromptPerSecond, timings.GenerationPerSecond, err
			density[i] = float64(timings.CachedPromptTokens+timings.ProcessedPromptTokens) / float64(len(content))
		})
	}
	group.Wait()
	if err := errors.Join(failures...); err != nil {
		return nil, 0, err
	}
	slices.Sort(prompt)
	slices.Sort(generation)
	return &tesserav1.Speed{
		Concurrency:               uint32(concurrency),
		PromptTokensPerSecond:     prompt[concurrency/2],
		GenerationTokensPerSecond: generation[concurrency/2],
	}, density[0], nil
}
