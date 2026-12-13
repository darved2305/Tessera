package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/darved2305/Tessera/internal/config"
	"github.com/darved2305/Tessera/internal/engine"
)

func runPrompt(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	cfg := config.Default()
	flags := newFlags("run", &cfg, stderr)
	addEngineFlags(flags, &cfg.Engine)
	maxTokens := flags.Int("max-tokens", 256, "output token limit")
	temperature := flags.Float64("temperature", 0.7, "sampling temperature")
	if err := parseFlags(flags, &cfg, args); err != nil {
		return err
	}
	prompt := strings.TrimSpace(strings.Join(flags.Args(), " "))
	if prompt == "" {
		return errors.New("a prompt is required")
	}
	if *maxTokens < 1 {
		return errors.New("max-tokens must be positive")
	}
	logger, err := cfg.Logger(stderr)
	if err != nil {
		return err
	}
	if err := cfg.Engine.Validate(); err != nil {
		return err
	}
	if cfg.Engine.ModelSHA256 != "" {
		if _, err := engine.VerifyModel(ctx, cfg.Engine.Model, cfg.Engine.ModelSHA256); err != nil {
			return err
		}
	}
	e, err := engine.Start(ctx, cfg.Engine, logger)
	if err != nil {
		return err
	}
	defer e.Stop()
	logger.Info("engine ready", "pid", e.PID(), "build", e.Properties().Build, "load", e.LoadDuration().Round(time.Millisecond))

	result, err := e.Client().Chat(ctx, engine.ChatRequest{
		Messages:    []engine.Message{{Role: "user", Content: prompt}},
		MaxTokens:   *maxTokens,
		Temperature: *temperature,
	}, func(text string) error {
		_, err := io.WriteString(stdout, printable(text))
		return err
	})
	fmt.Fprintln(stdout)
	if err != nil {
		return err
	}
	timings := result.Timings
	details := []any{
		"prompt_tokens", timings.CachedPromptTokens + timings.ProcessedPromptTokens,
		"generated_tokens", timings.GeneratedTokens,
		"text_chunks", result.TextChunks,
		"total", result.Elapsed.Round(time.Millisecond),
	}
	if result.FirstVisibleText != nil {
		details = append(details, "first_text", result.FirstVisibleText.Round(time.Millisecond))
	}
	logger.Info("answer complete", details...)
	return nil
}

func printable(text string) string {
	return strings.Map(func(r rune) rune {
		if r < ' ' && r != '\n' && r != '\t' || r >= 0x7f && r <= 0x9f {
			return -1
		}
		return r
	}, text)
}
