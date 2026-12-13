package main

import (
	"bufio"
	"errors"
	"io"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
)

var (
	listeningAddress = regexp.MustCompile(`address=(\S+)`)
	stateDirectories sync.Map
)

func stateOf(address string) string {
	directory, _ := stateDirectories.Load(address)
	return directory.(string)
}

type process struct {
	command *exec.Cmd
	exited  chan error
}

func startProcess(t *testing.T, stderr io.Writer, args ...string) *process {
	t.Helper()
	command := tesseraCommand(args...)
	command.Stderr = stderr
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	p := &process{command: command, exited: make(chan error, 1)}
	go func() { p.exited <- command.Wait() }()
	t.Cleanup(func() { command.Process.Kill() })
	return p
}

func (p *process) signal(t *testing.T, signal syscall.Signal) {
	t.Helper()
	if err := p.command.Process.Signal(signal); err != nil {
		t.Fatal(err)
	}
}

func (p *process) expectExit(t *testing.T, code int) {
	t.Helper()
	select {
	case err := <-p.exited:
		got := 0
		if exit, ok := errors.AsType[*exec.ExitError](err); ok {
			got = exit.ExitCode()
		}
		if got != code {
			t.Fatalf("exit code is %d, want %d", got, code)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("process did not exit")
	}
}

func startCoordinator(t *testing.T, address string) (*process, string) {
	t.Helper()
	directory := t.TempDir()
	if known, ok := stateDirectories.Load(address); ok {
		directory = known.(string)
	}
	logs, writer := io.Pipe()
	p := startProcess(t, writer, "serve", "--state-dir", directory, "--listen", address, "--heartbeat-interval-ms", "100", "--lease-timeout-ms", "500")
	lines := bufio.NewScanner(logs)
	for lines.Scan() {
		if match := listeningAddress.FindStringSubmatch(lines.Text()); match != nil {
			go io.Copy(io.Discard, logs)
			stateDirectories.Store(match[1], directory)
			return p, match[1]
		}
	}
	t.Fatal("coordinator did not start")
	return nil, ""
}

func startSimulatedWorker(t *testing.T, address, id string) *process {
	t.Helper()
	return startProcess(t, nil, "join", "--simulate", "--coordinator", address, "--token-file", stateOf(address)+"/worker.token", "--id", id)
}

func awaitWorker(t *testing.T, address, id string, description string, accept func(*tesserav1.Worker) bool) *tesserav1.Worker {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		output, err := tesseraCommand("status", "--json", "--coordinator", address, "--token-file", stateOf(address)+"/admin.token").Output()
		if err == nil {
			var cluster tesserav1.ListWorkersResponse
			if err := protojson.Unmarshal(output, &cluster); err != nil {
				t.Fatal(err)
			}
			var found *tesserav1.Worker
			for _, worker := range cluster.Workers {
				if worker.WorkerId == id {
					found = worker
				}
			}
			if accept(found) {
				return found
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s to be %s", id, description)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func inState(state tesserav1.SessionState) func(*tesserav1.Worker) bool {
	return func(worker *tesserav1.Worker) bool { return worker != nil && worker.State == state }
}

func TestClusterOfProcesses(t *testing.T) {
	const (
		connected    = tesserav1.SessionState_SESSION_STATE_CONNECTED
		disconnected = tesserav1.SessionState_SESSION_STATE_DISCONNECTED
		expired      = tesserav1.SessionState_SESSION_STATE_EXPIRED
	)
	coordinator, address := startCoordinator(t, "127.0.0.1:0")
	workers := make(map[string]*process)
	sessions := make(map[string]string)
	for _, id := range []string{"leaves", "crashes", "sleeps"} {
		workers[id] = startSimulatedWorker(t, address, id)
	}
	for id := range workers {
		worker := awaitWorker(t, address, id, "connected", inState(connected))
		if !worker.Simulated || !worker.Available {
			t.Fatalf("unexpected worker: %v", worker)
		}
		sessions[id] = worker.SessionId
	}
	reconnected := func(id string) func(*tesserav1.Worker) bool {
		return func(worker *tesserav1.Worker) bool {
			return inState(connected)(worker) && worker.SessionId != sessions[id]
		}
	}

	workers["leaves"].signal(t, syscall.SIGTERM)
	workers["leaves"].expectExit(t, 0)
	awaitWorker(t, address, "leaves", "gone", func(worker *tesserav1.Worker) bool { return worker == nil })

	workers["crashes"].signal(t, syscall.SIGKILL)
	awaitWorker(t, address, "crashes", "disconnected", inState(disconnected))
	workers["crashes"] = startSimulatedWorker(t, address, "crashes")
	awaitWorker(t, address, "crashes", "restarted", reconnected("crashes"))

	workers["sleeps"].signal(t, syscall.SIGSTOP)
	awaitWorker(t, address, "sleeps", "expired", inState(expired))
	workers["sleeps"].signal(t, syscall.SIGCONT)
	awaitWorker(t, address, "sleeps", "reconnected", reconnected("sleeps"))

	coordinator.signal(t, syscall.SIGTERM)
	coordinator.expectExit(t, 0)
	coordinator, _ = startCoordinator(t, address)
	for _, id := range []string{"crashes", "sleeps"} {
		awaitWorker(t, address, id, "connected to the new coordinator", inState(connected))
		workers[id].signal(t, syscall.SIGINT)
		workers[id].expectExit(t, 0)
	}
	coordinator.signal(t, syscall.SIGINT)
	coordinator.expectExit(t, 0)
}

func TestWorkerRestartsCrashedEngine(t *testing.T) {
	model := os.Getenv("TESSERA_TEST_MODEL")
	if model == "" {
		t.Skip("set TESSERA_TEST_MODEL to a GGUF file to run real inference")
	}
	link := t.TempDir() + "/model.gguf"
	if err := os.Symlink(model, link); err != nil {
		t.Fatal(err)
	}
	coordinator, address := startCoordinator(t, "127.0.0.1:0")
	worker := startProcess(t, nil, "join", "--coordinator", address, "--token-file", stateOf(address)+"/worker.token", "--id", "real", "--model", link, "--slots", "2")
	ready := func(worker *tesserav1.Worker) bool {
		return worker != nil && worker.Available && worker.Status.BusySlots != nil
	}
	first := awaitWorker(t, address, "real", "ready", ready)
	if first.Simulated || first.Status.TotalSlots != 2 || len(first.Status.Models) != 1 || len(first.Status.Models[0].Sha256) != 64 {
		t.Fatalf("unexpected worker: %v", first)
	}

	if err := exec.Command("pkill", "-KILL", "-f", "^[^ ]*llama-server .*"+link).Run(); err != nil {
		t.Fatal(err)
	}
	awaitWorker(t, address, "real", "unavailable", func(worker *tesserav1.Worker) bool {
		return worker != nil && !worker.Available && worker.Status.Health == tesserav1.RuntimeHealth_RUNTIME_HEALTH_FAILED
	})
	if second := awaitWorker(t, address, "real", "ready again", ready); second.SessionId != first.SessionId {
		t.Fatal("an engine crash ended the worker session")
	}

	worker.signal(t, syscall.SIGTERM)
	worker.expectExit(t, 0)
	if exec.Command("pgrep", "-f", link).Run() == nil {
		t.Fatal("an inference process survived the worker")
	}
	coordinator.signal(t, syscall.SIGTERM)
	coordinator.expectExit(t, 0)
}

func TestJoinReportsUnusableModel(t *testing.T) {
	if _, err := exec.LookPath("llama-server"); err != nil {
		t.Skip("llama-server is not installed")
	}
	coordinator, address := startCoordinator(t, "127.0.0.1:0")
	broken := t.TempDir() + "/broken.gguf"
	if err := os.WriteFile(broken, []byte("not a model"), 0o600); err != nil {
		t.Fatal(err)
	}
	output, err := tesseraCommand("join", "--coordinator", address, "--token-file", stateOf(address)+"/worker.token", "--id", "broken", "--model", broken).CombinedOutput()
	if err == nil || !strings.Contains(string(output), "failed to load model") {
		t.Fatalf("got %v: %s", err, output)
	}
	coordinator.signal(t, syscall.SIGTERM)
	coordinator.expectExit(t, 0)
}

func TestTokensAreRequiredAndSeparated(t *testing.T) {
	coordinator, address := startCoordinator(t, "127.0.0.1:0")
	state := stateOf(address)
	other, otherAddress := startCoordinator(t, "127.0.0.1:0")
	foreign := stateOf(otherAddress)
	for name, test := range map[string]struct {
		args []string
		want string
	}{
		"status with worker token": {[]string{"status", "--token-file", state + "/worker.token"}, "Unauthenticated"},
		"join with admin token":    {[]string{"join", "--simulate", "--id", "x", "--token-file", state + "/admin.token"}, "Unauthenticated"},
		"token of another cluster": {[]string{"status", "--token-file", foreign + "/admin.token"}, "does not match the token"},
		"key mistaken for a token": {[]string{"status", "--token-file", state + "/coordinator.key"}, "malformed"},
		"missing token file":       {[]string{"status", "--token-file", state + "/absent"}, "no such file"},
	} {
		t.Run(name, func(t *testing.T) {
			output, err := tesseraCommand(append(test.args, "--coordinator", address)...).CombinedOutput()
			if err == nil || !strings.Contains(string(output), test.want) {
				t.Fatalf("got %v: %s", err, output)
			}
		})
	}
	for _, p := range []*process{coordinator, other} {
		p.signal(t, syscall.SIGTERM)
		p.expectExit(t, 0)
	}
}

func TestPrintWorkersHidesStaleReadings(t *testing.T) {
	memory := uint64(8 << 30)
	var output strings.Builder
	err := printWorkers(&output, []*tesserav1.Worker{{
		WorkerId: "mac",
		State:    tesserav1.SessionState_SESSION_STATE_EXPIRED,
		Hardware: &tesserav1.Hardware{Hostname: "desk\x1b[2J", MemoryBytes: 16 << 30},
		Status:   &tesserav1.WorkerStatus{Health: tesserav1.RuntimeHealth_RUNTIME_HEALTH_READY, TotalSlots: 2, AvailableMemoryBytes: &memory},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if text := output.String(); strings.Contains(text, "ready") || strings.Contains(text, "8.0 GiB free") || strings.Contains(text, "\x1b") || !strings.Contains(text, "expired") {
		t.Fatalf("unexpected output:\n%s", text)
	}
}

func TestStoppingDuringStartupIsClean(t *testing.T) {
	coordinator, address := startCoordinator(t, "127.0.0.1:0")
	directory := t.TempDir()
	started, engine, model := directory+"/started", directory+"/engine", directory+"/model.gguf"
	if err := os.WriteFile(engine, []byte("#!/bin/sh\ntouch '"+started+"'\nexec sleep 60\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(model, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	worker := startProcess(t, nil, "join", "--coordinator", address, "--token-file", stateOf(address)+"/worker.token",
		"--id", "starting", "--engine", engine, "--model", model)
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if _, err := os.Stat(started); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the engine was never started")
		}
	}
	worker.signal(t, syscall.SIGTERM)
	worker.expectExit(t, 0)
	coordinator.signal(t, syscall.SIGTERM)
	coordinator.expectExit(t, 0)
}
