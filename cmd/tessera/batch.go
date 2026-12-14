package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"encoding/json"

	"github.com/darved2305/Tessera/internal/access"
	"github.com/darved2305/Tessera/internal/batch"
	"github.com/darved2305/Tessera/internal/config"
	"github.com/darved2305/Tessera/internal/worker"
)

func runBatch(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	cfg := config.Default()
	flags := newFlags("batch", &cfg, stderr)
	input := flags.String("input", "", "requests `file`, one JSON line each in the OpenAI batch format")
	output := flags.String("output", "", "results `file`; a rerun sends only the requests without an answer in it")
	flags.StringVar(&cfg.Batch.API, "api", cfg.Batch.API, "coordinator API `URL`")
	flags.StringVar(&cfg.Batch.APIKeyFile, "api-key-file", cfg.Batch.APIKeyFile, "API key `file`, the coordinator's own by default")
	flags.StringVar(&cfg.Batch.Deadline, "deadline", cfg.Batch.Deadline, "give up on unanswered requests at this `time`: 08:00, 2h or an RFC 3339 time")
	flags.IntVar(&cfg.Batch.Concurrency, "concurrency", cfg.Batch.Concurrency, "most requests in flight, 0 to follow what the coordinator accepts")
	if err := parseFlags(flags, &cfg, args); err != nil {
		return err
	}
	if *input == "" || *output == "" {
		return errors.New("--input and --output are required")
	}
	if cfg.Batch.Concurrency < 0 || cfg.Batch.RetryBaseMS < 1 || cfg.Batch.RetryMaxMS < cfg.Batch.RetryBaseMS {
		return errors.New("batch concurrency must not be negative and retry_max_ms must be at least retry_base_ms, which must be positive")
	}
	var deadline time.Time
	if cfg.Batch.Deadline != "" {
		var err error
		if deadline, err = worker.ParseUntil(cfg.Batch.Deadline, time.Now()); err != nil {
			return errors.New(strings.Replace(err.Error(), "--until", "--deadline", 1))
		}
	}
	key, err := readAPIKey(cfg.Batch.APIKeyFile)
	if err != nil {
		return err
	}
	file, err := os.Open(*input)
	if err != nil {
		return fmt.Errorf("open batch: %w", err)
	}
	items, err := batch.Read(file)
	file.Close()
	if err != nil {
		return err
	}
	done, err := previousResults(*output)
	if err != nil {
		return err
	}
	pending := slices.DeleteFunc(slices.Clone(items), func(item batch.Item) bool { return done[item.CustomID] })

	results, err := os.OpenFile(*output, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("open results: %w", err)
	}
	defer results.Close()
	started := time.Now()
	var (
		mu       sync.Mutex
		outcomes []batch.Outcome
	)
	err = batch.Run(ctx, batch.Config{
		API:         cfg.Batch.API,
		Key:         key,
		Client:      &http.Client{},
		Deadline:    deadline,
		RetryBase:   config.Milliseconds(cfg.Batch.RetryBaseMS),
		RetryMax:    config.Milliseconds(cfg.Batch.RetryMaxMS),
		Concurrency: cfg.Batch.Concurrency,
	}, pending, func(outcome batch.Outcome) error {
		line, err := json.Marshal(outcome)
		if err != nil {
			return err
		}
		if _, err := results.Write(append(line, '\n')); err != nil {
			return fmt.Errorf("write results: %w", err)
		}
		mu.Lock()
		outcomes = append(outcomes, outcome)
		mu.Unlock()
		return nil
	})
	if syncErr := results.Sync(); err == nil && syncErr != nil {
		err = fmt.Errorf("save results: %w", syncErr)
	}
	if err != nil {
		return err
	}
	report := summarize(items, len(items)-len(pending), outcomes, time.Since(started))
	settled, err := previousResults(*output)
	if err != nil {
		return err
	}
	report.check(items, settled)
	if _, err := io.WriteString(stdout, report.String()); err != nil {
		return err
	}
	if report.failed > 0 || report.problem != "" {
		return fmt.Errorf("%d of %d requests have no answer", report.failed+report.missing, len(items))
	}
	return nil
}

func readAPIKey(path string) (string, error) {
	if text := os.Getenv("TESSERA_API_KEY"); path == "" && text != "" {
		return strings.TrimSpace(text), nil
	}
	if path == "" {
		directory, err := coordinatorDirectory("")
		if err != nil {
			return "", err
		}
		path = filepath.Join(directory, access.APIKeyFile)
	}
	content, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("read API key: %w", err)
	}
	return strings.TrimSpace(string(content)), nil
}

func previousResults(path string) (map[string]bool, error) {
	file, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return map[string]bool{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("open results: %w", err)
	}
	defer file.Close()
	return batch.Previous(file)
}
