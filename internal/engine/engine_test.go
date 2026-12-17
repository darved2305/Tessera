package engine

import (
	"bufio"
	"context"
	"errors"
	"log/slog"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func eventually(t *testing.T, description string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting until %s", description)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func processGone(pid int) bool {
	return errors.Is(syscall.Kill(pid, 0), syscall.ESRCH)
}

func startFake(t *testing.T, behavior string) *Engine {
	t.Helper()
	e, err := Start(t.Context(), fakeConfig(fakeModel(t, behavior)), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(e.Stop)
	return e
}

func TestStopReleasesProcesses(t *testing.T) {
	for _, behavior := range []string{"normal", "stubborn"} {
		t.Run(behavior, func(t *testing.T) {
			e := startFake(t, behavior)
			if e.Err() != nil || e.LoadDuration() <= 0 || e.Properties().Slots != 1 {
				t.Fatalf("unexpected running state: %v %v %+v", e.Err(), e.LoadDuration(), e.Properties())
			}
			e.Stop()
			e.Stop()
			if !errors.Is(e.Err(), ErrStopped) {
				t.Fatalf("got %v, want %v", e.Err(), ErrStopped)
			}
			if !processGone(e.PID()) || !processGone(e.guard.Process.Pid) {
				t.Fatal("a process survived Stop")
			}
		})
	}
}

func TestStartFailuresReleaseProcesses(t *testing.T) {
	for behavior, want := range map[string]string{
		"reject":   "unsupported tensor layout",
		"impostor": "different model",
		"loading":  "deadline exceeded",
	} {
		t.Run(behavior, func(t *testing.T) {
			cfg := fakeConfig(fakeModel(t, behavior))
			if behavior == "loading" {
				cfg.StartupTimeoutMS = 700
			}
			_, err := Start(t.Context(), cfg, slog.New(slog.DiscardHandler))
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("got %v, want an error containing %q", err, want)
			}
			if exec.Command("pgrep", "-f", cfg.Model).Run() == nil {
				t.Fatal("a process survived the failed start")
			}
		})
	}
}

func TestUnlaunchableEngineExplainsWhy(t *testing.T) {
	cfg := fakeConfig(fakeModel(t, "normal"))
	cfg.Binary = fakeModel(t, "not a program")
	if err := os.Chmod(cfg.Binary, 0o700); err != nil {
		t.Fatal(err)
	}
	_, err := Start(t.Context(), cfg, slog.New(slog.DiscardHandler))
	if err == nil || !strings.Contains(err.Error(), "exec format error") || !strings.Contains(err.Error(), "exit status 127") {
		t.Fatalf("got %v, want the launch failure", err)
	}
}

func TestUnexpectedTerminationIsReported(t *testing.T) {
	e := startFake(t, "normal")
	if err := syscall.Kill(e.PID(), syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	<-e.Done()
	if e.Err() == nil || errors.Is(e.Err(), ErrStopped) {
		t.Fatalf("crash was reported as %v", e.Err())
	}
}

func TestEngineDiesWithItsGuard(t *testing.T) {
	e := startFake(t, "stubborn")
	if err := syscall.Kill(e.guard.Process.Pid, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	<-e.Done()
	eventually(t, "the engine exits", func() bool { return processGone(e.PID()) })
}

func TestEngineDiesWithKilledParent(t *testing.T) {
	parent := exec.Command(os.Args[0], abandonedParent, fakeModel(t, "normal"))
	parent.Stderr = os.Stderr
	output, err := parent.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := parent.Start(); err != nil {
		t.Fatal(err)
	}
	line, readErr := bufio.NewReader(output).ReadString('\n')
	parent.Process.Kill()
	parent.Wait()
	if readErr != nil {
		t.Fatal(readErr)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(line))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the orphaned engine exits", func() bool { return processGone(pid) })
}

func TestCancellationReleasesSlot(t *testing.T) {
	e := startFake(t, "normal")
	ctx, cancel := context.WithCancel(t.Context())
	result, err := e.Client().Chat(ctx, ChatRequest{MaxTokens: 1 << 20}, func(string) error {
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want cancellation", err)
	}
	if result.TextChunks == 0 || result.FirstVisibleText == nil {
		t.Fatalf("partial output was not accounted for: %+v", result)
	}
	eventually(t, "the slot is released", func() bool {
		busy, err := e.Client().BusySlots(t.Context())
		return err == nil && busy == 0
	})
}

func TestEngineEnvironmentDropsInheritedSettings(t *testing.T) {
	got := engineEnvironment([]string{"PATH=/bin", "LLAMA_ARG_HOST=0.0.0.0", "LLAMA_API_KEY=old"}, "new")
	if want := []string{"PATH=/bin", "LLAMA_API_KEY=new"}; !slices.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestLogTailIsBounded(t *testing.T) {
	logs := &logTail{logger: slog.New(slog.DiscardHandler)}
	for range 100 {
		logs.Write([]byte(strings.Repeat("x", 3*maxLineBytes)))
		logs.Write([]byte("\nsplit "))
		logs.Write([]byte("line\n"))
	}
	if len(logs.lines) != tailLines || logs.lines[tailLines-1] != "split line" {
		t.Fatalf("unexpected tail of %d lines ending in %q", len(logs.lines), logs.lines[len(logs.lines)-1])
	}
	for _, line := range logs.lines {
		if len(line) > maxLineBytes {
			t.Fatalf("kept a line of %d bytes", len(line))
		}
	}
}

func TestRestSlotsAreStartedAsEngineSlots(t *testing.T) {
	cfg := fakeConfig(fakeModel(t, "normal"))
	cfg.Slots, cfg.RestSlots = 2, 3
	e, err := Start(t.Context(), cfg, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer e.Stop()
	if e.Properties().Slots != 5 {
		t.Fatalf("the engine has %d slots, want 2 work slots and 3 rest slots", e.Properties().Slots)
	}
}

func TestPromptCacheSizeReachesTheEngine(t *testing.T) {
	for _, size := range []int{0, 512} {
		cfg := fakeConfig("model.gguf")
		cfg.CacheRAMMB = size
		arguments := serverArguments(cfg, 1)
		if got := argument(arguments, "--cache-ram"); got != strconv.Itoa(size) {
			t.Fatalf("the engine got --cache-ram %q, want %d", got, size)
		}
	}
}
