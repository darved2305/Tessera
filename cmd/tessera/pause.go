package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/darved2305/Tessera/internal/config"
	"github.com/darved2305/Tessera/internal/owner"
	"github.com/darved2305/Tessera/internal/worker"
)

const pauseCheckInterval = 25 * time.Millisecond

func pauseLending(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	cfg := config.Default()
	flags := newFlags("pause", &cfg, stderr)
	flags.StringVar(&cfg.Join.StateDirectory, "state-dir", cfg.Join.StateDirectory, "`directory` given to tessera join")
	flags.IntVar(&cfg.Join.Lending.PauseWaitMS, "wait-ms", cfg.Join.Lending.PauseWaitMS, "longest `milliseconds` to wait for the workers to stop")
	until := flags.String("until", "", "lend again at this `time`: 18:00, 90m or an RFC 3339 time, otherwise after tessera resume")
	directory, err := parseOwnerFlags(flags.NArg, func() error { return parseFlags(flags, &cfg, args) }, &cfg)
	if err != nil {
		return err
	}
	if cfg.Join.Lending.PauseWaitMS <= 0 {
		return errors.New("join lending pause_wait_ms must be positive")
	}
	var end time.Time
	if *until != "" {
		if end, err = worker.ParseUntil(*until, time.Now()); err != nil {
			return err
		}
	}
	began := time.Now()
	pause, err := owner.WritePause(directory, end)
	if err != nil {
		return err
	}
	ends := "until you run tessera resume"
	if !end.IsZero() {
		ends = "until " + end.Local().Format("2 January 15:04:05")
	}
	stopped, err := awaitPause(ctx, directory, pause, config.Milliseconds(cfg.Join.Lending.PauseWaitMS))
	if err != nil {
		return fmt.Errorf("this computer is paused %s, but %w", ends, err)
	}
	if len(stopped) == 0 {
		_, err = fmt.Fprintf(stdout, "Paused %s. No worker is running on this computer.\n", ends)
		return err
	}
	_, err = fmt.Fprintf(stdout, "Paused %s. %s stopped and gave back its memory in %v.\n", ends, strings.Join(stopped, ", "), time.Since(began).Round(10*time.Millisecond))
	return err
}

func resumeLending(_ context.Context, args []string, stdout, stderr io.Writer) error {
	cfg := config.Default()
	flags := newFlags("resume", &cfg, stderr)
	flags.StringVar(&cfg.Join.StateDirectory, "state-dir", cfg.Join.StateDirectory, "`directory` given to tessera join")
	directory, err := parseOwnerFlags(flags.NArg, func() error { return parseFlags(flags, &cfg, args) }, &cfg)
	if err != nil {
		return err
	}
	removed, err := owner.RemovePause(directory)
	if err != nil {
		return err
	}
	if !removed {
		_, err = fmt.Fprintln(stdout, "This computer was not paused.")
		return err
	}
	_, err = fmt.Fprintln(stdout, "Lending again. A worker started with --when-idle still waits until the computer is idle.")
	return err
}

func parseOwnerFlags(extra func() int, parse func() error, cfg *config.Config) (string, error) {
	if err := parse(); err != nil {
		return "", err
	}
	if extra() > 0 {
		return "", errors.New("unexpected argument, use --until to set an end")
	}
	directory, err := stateDirectory(cfg.Join.StateDirectory)
	if err != nil {
		return "", err
	}
	if _, err := os.Stat(directory); errors.Is(err, fs.ErrNotExist) {
		return "", fmt.Errorf("no worker has run with the state directory %s, pass the --state-dir given to tessera join", filepath.Clean(directory))
	} else if err != nil {
		return "", fmt.Errorf("open state directory: %w", err)
	}
	return directory, nil
}

func awaitPause(ctx context.Context, directory string, pause owner.Pause, longest time.Duration) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, longest)
	defer cancel()
	var seen []string
	for {
		running, err := owner.RunningWorkers(directory)
		if err != nil {
			return nil, err
		}
		var busy []string
		for _, report := range running {
			if !slices.Contains(seen, report.Worker) {
				seen = append(seen, report.Worker)
			}
			if report.Pause != pause.ID || report.Running > 0 || report.Loaded {
				busy = append(busy, report.Worker)
			}
		}
		if len(busy) == 0 {
			return seen, nil
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("%s did not stop in time", strings.Join(busy, ", "))
		case <-time.After(pauseCheckInterval):
		}
	}
}
