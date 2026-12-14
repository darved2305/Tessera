package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/darved2305/Tessera/internal/config"
)

var testHome string

const runAsTessera = "TESSERA_TEST_RUN_MAIN"

// childGrace is left before the test deadline for children to be stopped and
// for the test to report which command hung.
const childGrace = 5 * time.Second

func TestMain(m *testing.M) {
	if os.Getenv(runAsTessera) != "" {
		main()
	}
	var err error
	if testHome, err = os.MkdirTemp("", "tessera-test-home"); err != nil {
		panic(err)
	}
	code := m.Run()
	os.RemoveAll(testHome)
	os.Exit(code)
}

// tesseraCommand runs the test binary as tessera. The child is stopped when
// the test ends and shortly before the test deadline, so a hung command fails
// its test instead of outliving go test's timeout.
func tesseraCommand(t *testing.T, args ...string) *exec.Cmd {
	ctx := t.Context()
	if deadline, ok := t.Deadline(); ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline.Add(-childGrace))
		t.Cleanup(cancel)
	}
	command := exec.CommandContext(ctx, os.Args[0], args...)
	command.WaitDelay = childGrace
	command.Env = append(os.Environ(), runAsTessera+"=1", "GORACE=atexit_sleep_ms=0 halt_on_error=1", "HOME="+testHome)
	return command
}

func TestFlagsOverrideFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tessera.json")
	if err := os.WriteFile(path, []byte(`{"log_level":"warn","engine":{"slots":3,"context_per_slot":2048}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := config.Default()
	flags := newFlags("run", &cfg, t.Output())
	addEngineFlags(flags, &cfg.Engine)
	if err := parseFlags(flags, &cfg, []string{"--slots", "2", "--config", path, "hello"}); err != nil {
		t.Fatal(err)
	}
	if cfg.Engine.Slots != 2 || cfg.Engine.ContextPerSlot != 2048 || cfg.LogLevel != "warn" || flags.Arg(0) != "hello" {
		t.Fatalf("unexpected configuration %+v with arguments %q", cfg, flags.Args())
	}
}

func TestIntList(t *testing.T) {
	list := intList{9}
	if err := list.Set("128, 512"); err != nil || !slices.Equal(list, []int{128, 512}) || list.String() != "128,512" {
		t.Fatalf("got %v, %v", list, err)
	}
	if err := list.Set("1,,2"); err == nil {
		t.Fatal("an empty element was accepted")
	}
}

func TestPrintableDropsTerminalControls(t *testing.T) {
	if got := printable("a\x1b[2Jb\r\n\tc\u009b世界\x7f"); got != "a[2Jb\n\tc世界" {
		t.Fatalf("got %q", got)
	}
}

func TestCommandErrors(t *testing.T) {
	for name, test := range map[string]struct {
		args []string
		code int
		want string
	}{
		"no command":      {nil, 2, "Usage:"},
		"unknown command": {[]string{"frobnicate"}, 2, "unknown command"},
		"missing model":   {[]string{"run", "hello"}, 1, "a model is required"},
		"missing prompt":  {[]string{"run"}, 1, "a prompt is required"},
		"help":            {[]string{"help"}, 0, "Usage:"},
	} {
		t.Run(name, func(t *testing.T) {
			var output bytes.Buffer
			if code := execute(t.Context(), test.args, &output, &output); code != test.code {
				t.Fatalf("got exit code %d, want %d", code, test.code)
			}
			if !strings.Contains(output.String(), test.want) {
				t.Fatalf("got %q, want %q", output.String(), test.want)
			}
		})
	}
}

func TestHardwareJSON(t *testing.T) {
	output, err := tesseraCommand(t, "hardware", "--json", "--engine", "absent-engine").Output()
	if err != nil {
		t.Fatal(err)
	}
	var report struct {
		Memory struct {
			TotalBytes uint64 `json:"total_bytes"`
		} `json:"memory"`
		RuntimeError string `json:"runtime_error"`
	}
	if err := json.Unmarshal(output, &report); err != nil {
		t.Fatal(err)
	}
	if report.Memory.TotalBytes == 0 || report.RuntimeError == "" {
		t.Fatalf("unexpected report: %s", output)
	}
}

func TestInterruptedRunReleasesEngine(t *testing.T) {
	model := os.Getenv("TESSERA_TEST_MODEL")
	if model == "" {
		t.Skip("set TESSERA_TEST_MODEL to a GGUF file to run real inference")
	}
	for name, test := range map[string]struct {
		signal syscall.Signal
		code   int
	}{
		"interrupt": {syscall.SIGINT, 130},
		"kill":      {syscall.SIGKILL, -1},
	} {
		t.Run(name, func(t *testing.T) {
			link := filepath.Join(t.TempDir(), "model.gguf")
			if err := os.Symlink(model, link); err != nil {
				t.Fatal(err)
			}
			command := tesseraCommand(t, "run", "--model", link, "--max-tokens", "4000", "Count from one to ten thousand in words.")
			output, err := command.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err := command.Start(); err != nil {
				t.Fatal(err)
			}
			if _, err := output.Read(make([]byte, 1)); err != nil {
				t.Fatal(err)
			}
			if err := command.Process.Signal(test.signal); err != nil {
				t.Fatal(err)
			}
			if exit, ok := errors.AsType[*exec.ExitError](command.Wait()); !ok || exit.ExitCode() != test.code {
				t.Fatalf("unexpected exit: %v", exit)
			}
			deadline := time.Now().Add(10 * time.Second)
			for exec.Command("pgrep", "-f", link).Run() == nil {
				if time.Now().After(deadline) {
					t.Fatal("an inference process survived")
				}
				time.Sleep(20 * time.Millisecond)
			}
		})
	}
}

func TestFlagsFirst(t *testing.T) {
	cfg := config.Default()
	flags := newFlags("model approve", &cfg, t.Output())
	flags.String("state-dir", "", "")
	flags.Bool("quiet", false, "")
	for name, test := range map[string]struct{ in, want []string }{
		"flags already first":     {[]string{"--state-dir", "d", "f"}, []string{"--state-dir", "d", "--", "f"}},
		"file first":              {[]string{"f", "--state-dir", "d"}, []string{"--state-dir", "d", "--", "f"}},
		"inline value":            {[]string{"f", "--state-dir=d"}, []string{"--state-dir=d", "--", "f"}},
		"single dash":             {[]string{"f", "-state-dir", "d"}, []string{"-state-dir", "d", "--", "f"}},
		"boolean takes no value":  {[]string{"--quiet", "f"}, []string{"--quiet", "--", "f"}},
		"file named like a flag":  {[]string{"--state-dir", "d", "--", "-odd.gguf"}, []string{"--state-dir", "d", "--", "-odd.gguf"}},
		"value that looks a flag": {[]string{"--state-dir", "-d", "f"}, []string{"--state-dir", "-d", "--", "f"}},
		"missing value":           {[]string{"f", "--state-dir"}, []string{"--state-dir", "--", "f"}},
		"unknown flag kept":       {[]string{"f", "--nope"}, []string{"--nope", "--", "f"}},
		"no arguments":            {nil, nil},
	} {
		t.Run(name, func(t *testing.T) {
			if got := flagsFirst(flags, test.in); !slices.Equal(got, test.want) {
				t.Fatalf("got %q, want %q", got, test.want)
			}
		})
	}
}
