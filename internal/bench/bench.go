package bench

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/darved2305/Tessera/internal/config"
	"github.com/darved2305/Tessera/internal/engine"
	"github.com/darved2305/Tessera/internal/hardware"
)

const warmupRequests = 3

type Options struct {
	PromptTokens []int  `json:"prompt_tokens"`
	Concurrency  []int  `json:"concurrency"`
	OutputTokens int    `json:"output_tokens"`
	Repetitions  int    `json:"repetitions"`
	ColdStarts   int    `json:"cold_starts"`
	Seed         uint64 `json:"seed"`
}

type Report struct {
	StartedAt     time.Time              `json:"started_at"`
	Revision      string                 `json:"revision"`
	Hardware      hardware.Info          `json:"hardware"`
	Runtime       engine.Runtime         `json:"runtime"`
	Model         Model                  `json:"model"`
	Engine        EngineSettings         `json:"engine"`
	Options       Options                `json:"options"`
	ColdStarts    []ColdStart            `json:"cold_starts"`
	Cells         []Cell                 `json:"cells"`
	PrefixReuse   PrefixReuse            `json:"prefix_reuse"`
	IdleMemory    hardware.ProcessMemory `json:"idle_memory"`
	FinalMemory   hardware.ProcessMemory `json:"final_memory"`
	FinalPressure string                 `json:"final_pressure,omitempty"`
}

type Model struct {
	File         string `json:"file"`
	SHA256       string `json:"sha256"`
	Bytes        int64  `json:"bytes"`
	Quantization string `json:"quantization"`
}

type EngineSettings struct {
	Slots          int    `json:"slots"`
	ContextPerSlot int    `json:"context_per_slot"`
	GPULayers      string `json:"gpu_layers"`
}

type ColdStart struct {
	LoadMS float64 `json:"load_ms"`
	First  Sample  `json:"first"`
	Second Sample  `json:"second"`
}

type Cell struct {
	PromptTokens       int          `json:"prompt_tokens"`
	Concurrency        int          `json:"concurrency"`
	WallMS             float64      `json:"wall_ms"`
	OutputTokensPerSec float64      `json:"output_tokens_per_second"`
	FirstTextMS        Distribution `json:"first_text_ms"`
	PromptPerSec       Distribution `json:"prompt_tokens_per_second"`
	GenerationPerSec   Distribution `json:"generation_tokens_per_second"`
	TotalMS            Distribution `json:"total_ms"`
	Samples            []Sample     `json:"samples"`
}

type PrefixReuse struct {
	Initial  Sample `json:"initial"`
	Repeated Sample `json:"repeated"`
}

type Sample struct {
	FirstTextMS      *float64 `json:"first_text_ms,omitempty"`
	TotalMS          float64  `json:"total_ms"`
	CachedTokens     int      `json:"cached_prompt_tokens"`
	ProcessedTokens  int      `json:"processed_prompt_tokens"`
	GeneratedTokens  int      `json:"generated_tokens"`
	TextChunks       int      `json:"text_chunks"`
	PromptPerSec     float64  `json:"prompt_tokens_per_second"`
	GenerationPerSec float64  `json:"generation_tokens_per_second"`
}

type Distribution struct {
	Min    float64 `json:"min"`
	Median float64 `json:"median"`
	Max    float64 `json:"max"`
}

func (o Options) Validate(contextPerSlot int) error {
	if len(o.PromptTokens) == 0 || len(o.Concurrency) == 0 {
		return errors.New("at least one prompt length and one concurrency level are required")
	}
	if slices.Min(o.PromptTokens) < 1 || slices.Min(o.Concurrency) < 1 {
		return errors.New("prompt lengths and concurrency levels must be positive")
	}
	if o.OutputTokens < 2 || o.Repetitions < 1 || o.ColdStarts < 1 {
		return errors.New("at least two output tokens, one repetition and one cold start are required")
	}
	if needed := slices.Max(o.PromptTokens) + o.OutputTokens; needed > contextPerSlot {
		return fmt.Errorf("the longest request needs %d tokens, each slot has %d", needed, contextPerSlot)
	}
	return nil
}

func Run(ctx context.Context, cfg config.Engine, options Options, logger *slog.Logger) (Report, error) {
	if err := options.Validate(cfg.ContextPerSlot); err != nil {
		return Report{}, err
	}
	cfg.Slots = slices.Max(options.Concurrency)
	report, err := describe(ctx, cfg, options)
	if err != nil {
		return Report{}, err
	}
	prompts := &promptSource{random: rand.New(rand.NewPCG(options.Seed, 0))}

	for trial := range options.ColdStarts {
		logger.Info("measuring cold start", "trial", trial+1, "of", options.ColdStarts)
		measured, err := measureColdStart(ctx, cfg, options, prompts, logger)
		if err != nil {
			return Report{}, err
		}
		report.ColdStarts = append(report.ColdStarts, measured)
	}
	if err := measureWarm(ctx, cfg, options, prompts, logger, &report); err != nil {
		return Report{}, err
	}
	return report, nil
}

func describe(ctx context.Context, cfg config.Engine, options Options) (Report, error) {
	if err := cfg.Validate(); err != nil {
		return Report{}, err
	}
	machine, err := hardware.Detect(ctx)
	if err != nil {
		return Report{}, err
	}
	runtime, err := engine.Discover(ctx, cfg.Binary)
	if err != nil {
		return Report{}, err
	}
	digest, err := engine.VerifyModel(ctx, cfg.Model, cfg.ModelSHA256)
	if err != nil {
		return Report{}, err
	}
	file, err := os.Stat(cfg.Model)
	if err != nil {
		return Report{}, err
	}
	return Report{
		StartedAt: time.Now().UTC(),
		Revision:  revision(),
		Hardware:  machine,
		Runtime:   runtime,
		Model:     Model{File: filepath.Base(cfg.Model), SHA256: digest, Bytes: file.Size()},
		Engine:    EngineSettings{Slots: cfg.Slots, ContextPerSlot: cfg.ContextPerSlot, GPULayers: cfg.GPULayers},
		Options:   options,
	}, nil
}

func revision() string {
	build, ok := debug.ReadBuildInfo()
	if !ok {
		return "unknown"
	}
	commit, modified := "unknown", ""
	for _, setting := range build.Settings {
		switch {
		case setting.Key == "vcs.revision":
			commit = setting.Value
		case setting.Key == "vcs.modified" && setting.Value == "true":
			modified = " with uncommitted changes"
		}
	}
	return commit + modified
}

func measureColdStart(ctx context.Context, cfg config.Engine, options Options, prompts *promptSource, logger *slog.Logger) (ColdStart, error) {
	e, err := engine.Start(ctx, cfg, logger)
	if err != nil {
		return ColdStart{}, err
	}
	defer e.Stop()
	measured := ColdStart{LoadMS: milliseconds(e.LoadDuration())}
	for _, sample := range []*Sample{&measured.First, &measured.Second} {
		prompt, err := prompts.next(ctx, e.Client(), options.PromptTokens[0])
		if err != nil {
			return ColdStart{}, err
		}
		if *sample, err = complete(ctx, e.Client(), prompt, options.OutputTokens, false); err != nil {
			return ColdStart{}, err
		}
	}
	return measured, nil
}

func measureWarm(ctx context.Context, cfg config.Engine, options Options, prompts *promptSource, logger *slog.Logger, report *Report) error {
	e, err := engine.Start(ctx, cfg, logger)
	if err != nil {
		return err
	}
	defer e.Stop()
	report.Model.Quantization = e.Properties().Quantization
	if report.IdleMemory, err = hardware.ReadProcessMemory(ctx, e.PID()); err != nil {
		return err
	}
	for range warmupRequests {
		prompt, err := prompts.next(ctx, e.Client(), options.PromptTokens[0])
		if err != nil {
			return err
		}
		if _, err := complete(ctx, e.Client(), prompt, options.OutputTokens, false); err != nil {
			return err
		}
	}
	for _, promptTokens := range options.PromptTokens {
		for _, concurrency := range options.Concurrency {
			logger.Info("measuring warm requests", "prompt_tokens", promptTokens, "concurrency", concurrency)
			cell, err := measureCell(ctx, e.Client(), options, prompts, promptTokens, concurrency)
			if err != nil {
				return err
			}
			report.Cells = append(report.Cells, cell)
		}
	}
	if report.PrefixReuse, err = measurePrefixReuse(ctx, e.Client(), options, prompts); err != nil {
		return err
	}
	if report.FinalMemory, err = hardware.ReadProcessMemory(ctx, e.PID()); err != nil {
		return err
	}
	status, err := hardware.ReadMemoryStatus()
	if err != nil {
		return err
	}
	report.FinalPressure = status.Pressure
	return nil
}

func measureCell(ctx context.Context, client *engine.Client, options Options, prompts *promptSource, promptTokens, concurrency int) (Cell, error) {
	requests := make([][]int, concurrency*options.Repetitions)
	for i := range requests {
		prompt, err := prompts.next(ctx, client, promptTokens)
		if err != nil {
			return Cell{}, err
		}
		requests[i] = prompt
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	samples := make([]Sample, len(requests))
	var clients sync.WaitGroup
	started := time.Now()
	for worker := range concurrency {
		clients.Go(func() {
			for i := worker; i < len(requests); i += concurrency {
				sample, err := complete(ctx, client, requests[i], options.OutputTokens, false)
				if err != nil {
					cancel(err)
					return
				}
				samples[i] = sample
			}
		})
	}
	clients.Wait()
	wall := time.Since(started)
	if err := context.Cause(ctx); err != nil {
		return Cell{}, err
	}
	return summarize(promptTokens, concurrency, wall, samples)
}

func measurePrefixReuse(ctx context.Context, client *engine.Client, options Options, prompts *promptSource) (PrefixReuse, error) {
	prompt, err := prompts.next(ctx, client, slices.Max(options.PromptTokens))
	if err != nil {
		return PrefixReuse{}, err
	}
	var measured PrefixReuse
	for _, sample := range []*Sample{&measured.Initial, &measured.Repeated} {
		if *sample, err = complete(ctx, client, prompt, options.OutputTokens, true); err != nil {
			return PrefixReuse{}, err
		}
	}
	return measured, nil
}

func complete(ctx context.Context, client *engine.Client, prompt []int, outputTokens int, reusePrefix bool) (Sample, error) {
	request := engine.CompletionRequest{Prompt: prompt, MaxTokens: outputTokens, ReusePrefix: reusePrefix}
	result, err := client.Complete(ctx, request, func(string) error { return nil })
	if err != nil {
		return Sample{}, err
	}
	timings := result.Timings
	if timings.CachedPromptTokens+timings.ProcessedPromptTokens != len(prompt) || timings.GeneratedTokens != outputTokens {
		return Sample{}, fmt.Errorf("engine processed %d prompt and %d output tokens, expected %d and %d",
			timings.CachedPromptTokens+timings.ProcessedPromptTokens, timings.GeneratedTokens, len(prompt), outputTokens)
	}
	sample := Sample{
		TotalMS:          milliseconds(result.Elapsed),
		CachedTokens:     timings.CachedPromptTokens,
		ProcessedTokens:  timings.ProcessedPromptTokens,
		GeneratedTokens:  timings.GeneratedTokens,
		TextChunks:       result.TextChunks,
		PromptPerSec:     timings.PromptPerSecond,
		GenerationPerSec: timings.GenerationPerSecond,
	}
	if result.FirstVisibleText != nil {
		first := milliseconds(*result.FirstVisibleText)
		sample.FirstTextMS = &first
	}
	return sample, nil
}

func summarize(promptTokens, concurrency int, wall time.Duration, samples []Sample) (Cell, error) {
	var first, prompt, generation, total []float64
	generated := 0
	for _, sample := range samples {
		if sample.FirstTextMS == nil {
			return Cell{}, errors.New("a request finished without visible text")
		}
		first = append(first, *sample.FirstTextMS)
		prompt = append(prompt, sample.PromptPerSec)
		generation = append(generation, sample.GenerationPerSec)
		total = append(total, sample.TotalMS)
		generated += sample.GeneratedTokens
	}
	return Cell{
		PromptTokens:       promptTokens,
		Concurrency:        concurrency,
		WallMS:             milliseconds(wall),
		OutputTokensPerSec: float64(generated) / wall.Seconds(),
		FirstTextMS:        distribution(first),
		PromptPerSec:       distribution(prompt),
		GenerationPerSec:   distribution(generation),
		TotalMS:            distribution(total),
		Samples:            samples,
	}, nil
}

func distribution(values []float64) Distribution {
	sorted := slices.Sorted(slices.Values(values))
	middle := len(sorted) / 2
	median := sorted[middle]
	if len(sorted)%2 == 0 {
		median = (sorted[middle-1] + sorted[middle]) / 2
	}
	return Distribution{Min: sorted[0], Median: median, Max: sorted[len(sorted)-1]}
}

func milliseconds(duration time.Duration) float64 {
	return float64(duration) / float64(time.Millisecond)
}

var vocabulary = strings.Fields(`river stone window market engine signal garden copper
	winter paper bridge number forest shadow doctor planet velvet harbor
	simple orange mirror travel silver valley carbon marble rocket thunder`)

type promptSource struct {
	random *rand.Rand
}

func (p *promptSource) next(ctx context.Context, client *engine.Client, tokens int) ([]int, error) {
	words := make([]string, tokens)
	for i := range words {
		words[i] = vocabulary[p.random.IntN(len(vocabulary))]
	}
	encoded, err := client.Tokenize(ctx, strings.Join(words, " "))
	if err != nil {
		return nil, err
	}
	if len(encoded) < tokens {
		return nil, fmt.Errorf("prompt has %d tokens, needed %d", len(encoded), tokens)
	}
	return encoded[:tokens], nil
}
