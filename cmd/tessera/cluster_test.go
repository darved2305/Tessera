package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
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
	apiAddress       = regexp.MustCompile(`api=(\S+)`)
	stateDirectories sync.Map
	apiAddresses     sync.Map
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
	command := tesseraCommand(t, args...)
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
	p := startProcess(t, writer, "serve", "--state-dir", directory, "--listen", address, "--api-listen", "127.0.0.1:0", "--heartbeat-interval-ms", "100", "--lease-timeout-ms", "500")
	lines := bufio.NewScanner(logs)
	api := ""
	for lines.Scan() {
		if match := apiAddress.FindStringSubmatch(lines.Text()); match != nil {
			api = match[1]
		}
		if match := listeningAddress.FindStringSubmatch(lines.Text()); match != nil {
			go io.Copy(io.Discard, logs)
			stateDirectories.Store(match[1], directory)
			apiAddresses.Store(match[1], api)
			return p, match[1]
		}
	}
	t.Fatal("coordinator did not start")
	return nil, ""
}

func workerToken(t *testing.T, address, id string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "worker.token")
	output, err := tesseraCommand(t, "token", "create", "--state-dir", stateOf(address), "--id", id, "--output", path).CombinedOutput()
	if err != nil {
		t.Fatalf("create token: %v: %s", err, output)
	}
	return path
}

func startSimulatedWorker(t *testing.T, address, id string) *process {
	t.Helper()
	return startProcess(t, nil, "join", "--simulate", "--coordinator", address, "--token-file", workerToken(t, address, id), "--id", id)
}

func awaitWorker(t *testing.T, address, id string, description string, accept func(*tesserav1.Worker) bool) *tesserav1.Worker {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		output, err := tesseraCommand(t, "status", "--json", "--coordinator", address, "--token-file", stateOf(address)+"/admin.token").Output()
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
	worker := startProcess(t, nil, "join", "--coordinator", address, "--token-file", workerToken(t, address, "real"), "--id", "real", "--model", link, "--slots", "2")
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

func askAPI(t *testing.T, address, model, question string, tokens int, stream bool) (*http.Response, error) {
	t.Helper()
	return askAPIContext(t.Context(), t, address, model, question, tokens, stream)
}

func askAPIContext(ctx context.Context, t *testing.T, address, model, question string, tokens int, stream bool) (*http.Response, error) {
	t.Helper()
	return sendChat(ctx, t, address, fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":%q}],"max_tokens":%d,"temperature":0,"stream":%v}`, model, question, tokens, stream))
}

func sendChat(ctx context.Context, t *testing.T, address, body string) (*http.Response, error) {
	t.Helper()
	key, err := os.ReadFile(stateOf(address) + "/api.key")
	if err != nil {
		t.Fatal(err)
	}
	api, _ := apiAddresses.Load(address)
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+api.(string)+"/v1/chat/completions", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(key)))
	return http.DefaultClient.Do(request)
}

func TestRequestSurvivesWorkerCrash(t *testing.T) {
	coordinator, address := startCoordinator(t, "127.0.0.1:0")
	join := func(id, rate string) *process {
		p := startProcess(t, nil, "join", "--simulate", "--simulated-prompt-rate", rate, "--coordinator", address,
			"--token-file", workerToken(t, address, id), "--id", id)
		awaitWorker(t, address, id, "available", func(worker *tesserav1.Worker) bool { return worker != nil && worker.Available })
		return p
	}
	slow := join("slow", "1")
	type outcome struct {
		worker, attempts, body string
		err                    error
	}
	results := make(chan outcome, 1)
	go func() {
		response, err := askAPI(t, address, "simulated", "one two three four five six seven eight nine ten", 3, true)
		if err != nil {
			results <- outcome{err: err}
			return
		}
		defer response.Body.Close()
		body, err := io.ReadAll(response.Body)
		results <- outcome{response.Header.Get("Tessera-Worker"), response.Header.Get("Tessera-Attempts"), string(body), err}
	}()
	awaitWorker(t, address, "slow", "busy", func(worker *tesserav1.Worker) bool { return worker != nil && worker.ReservedSlots == 1 })
	fast := join("fast", "1000")
	slow.signal(t, syscall.SIGKILL)
	if got := <-results; got.err != nil || got.worker != "fast" || got.attempts != "2" || strings.Count(got.body, "simulated-1 ") != 1 || !strings.Contains(got.body, "[DONE]") {
		t.Fatalf("unexpected outcome: %+v", got)
	}
	fast.signal(t, syscall.SIGTERM)
	fast.expectExit(t, 0)
	coordinator.signal(t, syscall.SIGTERM)
	coordinator.expectExit(t, 0)
}

func TestRealModelThroughCluster(t *testing.T) {
	model := os.Getenv("TESSERA_TEST_MODEL")
	if model == "" {
		t.Skip("set TESSERA_TEST_MODEL to a GGUF file to run real inference")
	}
	coordinator, address := startCoordinator(t, "127.0.0.1:0")
	worker := startProcess(t, nil, "join", "--coordinator", address, "--token-file", workerToken(t, address, "real"), "--id", "real", "--model", model, "--slots", "2")
	awaitWorker(t, address, "real", "available", func(worker *tesserav1.Worker) bool { return worker != nil && worker.Available })
	for _, stream := range []bool{false, true} {
		response, err := askAPI(t, address, filepath.Base(model), "What is the capital of France? Answer in one word.", 16, stream)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(response.Body)
		response.Body.Close()
		if err != nil || response.StatusCode != http.StatusOK || !strings.Contains(string(body), "Paris") {
			t.Fatalf("stream=%v: got %d %v: %s", stream, response.StatusCode, err, body)
		}
	}
	key, err := os.ReadFile(stateOf(address) + "/api.key")
	if err != nil {
		t.Fatal(err)
	}
	api, _ := apiAddresses.Load(address)
	body := fmt.Sprintf(`{"model":%q,"max_tokens":60,"temperature":0,"stream":true,"tools":[{"name":"get_weather","description":"Get the weather in a city","input_schema":{"type":"object","properties":{"city":{"type":"string"}},"required":["city"]}}],"messages":[{"role":"user","content":[{"type":"text","text":"What is the weather in Paris? Use the tool."}]}]}`, filepath.Base(model))
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+api.(string)+"/v1/messages", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("X-Api-Key", strings.TrimSpace(string(key)))
	called, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	events, err := io.ReadAll(called.Body)
	called.Body.Close()
	if text := string(events); err != nil || !strings.Contains(text, `"name":"get_weather"`) || !strings.Contains(text, "event: message_stop") || strings.Contains(text, filepath.Dir(model)) {
		t.Fatalf("tool call returned %d, %v: %s", called.StatusCode, err, text)
	}

	tooLong, err := askAPI(t, address, filepath.Base(model), strings.Repeat("word ", 10_000), 16, true)
	if err != nil {
		t.Fatal(err)
	}
	tooLong.Body.Close()
	if tooLong.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("a prompt beyond the context returned %d", tooLong.StatusCode)
	}

	abandoned, err := askAPI(t, address, filepath.Base(model), "Count from one to ten thousand in words.", 3000, true)
	if err != nil {
		t.Fatal(err)
	}
	abandoned.Body.Read(make([]byte, 1))
	abandoned.Body.Close()
	awaitWorker(t, address, "real", "idle after a closed request", func(worker *tesserav1.Worker) bool {
		return worker != nil && worker.ReservedSlots == 0 && worker.Status.GetBusySlots() == 0
	})
	worker.signal(t, syscall.SIGTERM)
	worker.expectExit(t, 0)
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
	output, err := tesseraCommand(t, "join", "--coordinator", address, "--token-file", workerToken(t, address, "broken"), "--id", "broken", "--model", broken).CombinedOutput()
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
		"status with worker token": {[]string{"status", "--token-file", workerToken(t, address, "w")}, "Unauthenticated"},
		"join with admin token":    {[]string{"join", "--simulate", "--id", "x", "--token-file", state + "/admin.token"}, "Unauthenticated"},
		"token of another cluster": {[]string{"status", "--token-file", foreign + "/admin.token"}, "does not match the token"},
		"key mistaken for a token": {[]string{"status", "--token-file", state + "/coordinator.key"}, "malformed"},
		"missing token file":       {[]string{"status", "--token-file", state + "/absent"}, "no such file"},
	} {
		t.Run(name, func(t *testing.T) {
			output, err := tesseraCommand(t, append(test.args, "--coordinator", address)...).CombinedOutput()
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
	worker := startProcess(t, nil, "join", "--coordinator", address, "--token-file", workerToken(t, address, "starting"),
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

func TestConversationsResumeAfterWorkerRestart(t *testing.T) {
	model := os.Getenv("TESSERA_TEST_MODEL")
	if model == "" {
		t.Skip("set TESSERA_TEST_MODEL to a GGUF file to run real inference")
	}
	coordinator, address := startCoordinator(t, "127.0.0.1:0")
	configuration := filepath.Join(t.TempDir(), "worker.json")
	if err := os.WriteFile(configuration, []byte(`{"memory":{"min_saving_ms":0}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	state := filepath.Join(t.TempDir(), "state with spaces")
	available := func(worker *tesserav1.Worker) bool { return worker != nil && worker.Available }
	join := func() *process {
		p := startProcess(t, os.Stderr, "join", "--config", configuration, "--coordinator", address, "--token-file", workerToken(t, address, "recall"),
			"--id", "recall", "--state-dir", state, "--model", model, "--log-level", "warn")
		awaitWorker(t, address, "recall", "available", available)
		return p
	}
	cachedTokens := func(topic string) int {
		response, err := askAPI(t, address, filepath.Base(model), topic+strings.Repeat(" and more detail", 100), 4, false)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		var body struct {
			Usage struct {
				Details struct {
					Cached int `json:"cached_tokens"`
				} `json:"prompt_tokens_details"`
			} `json:"usage"`
		}
		if err := json.NewDecoder(response.Body).Decode(&body); err != nil || response.StatusCode != http.StatusOK {
			t.Fatalf("got %d, %v", response.StatusCode, err)
		}
		return body.Usage.Details.Cached
	}

	worker := join()
	if cachedTokens("lighthouses") > 50 || cachedTokens("volcanoes") > 50 {
		t.Fatal("a new conversation was already remembered")
	}
	if cached := cachedTokens("lighthouses"); cached < 250 {
		t.Fatalf("only %d tokens were reused after another conversation", cached)
	}
	worker.signal(t, syscall.SIGTERM)
	worker.expectExit(t, 0)
	worker = join()
	for _, topic := range []string{"volcanoes", "lighthouses"} {
		if cached := cachedTokens(topic); cached < 250 {
			t.Fatalf("only %d tokens of %s were reused after a restart", cached, topic)
		}
	}
	worker.signal(t, syscall.SIGTERM)
	worker.expectExit(t, 0)
	coordinator.signal(t, syscall.SIGTERM)
	coordinator.expectExit(t, 0)
}

func TestUnsafeWorkerIdentityIsRefused(t *testing.T) {
	coordinator, address := startCoordinator(t, "127.0.0.1:0")
	for _, id := range []string{"..", "../../escape", "a/b"} {
		output, err := tesseraCommand(t, "join", "--simulate", "--coordinator", address, "--token-file", workerToken(t, address, "x"), "--id", id).CombinedOutput()
		if err == nil || !strings.Contains(string(output), "worker") {
			t.Fatalf("%q: got %v: %s", id, err, output)
		}
	}
	coordinator.signal(t, syscall.SIGTERM)
	coordinator.expectExit(t, 0)
}

func TestWorkerTokenNamesAndLimitsItsWorker(t *testing.T) {
	coordinator, address := startCoordinator(t, "127.0.0.1:0")
	token := workerToken(t, address, "mac")
	output, err := tesseraCommand(t, "join", "--simulate", "--coordinator", address, "--token-file", token, "--id", "desk").CombinedOutput()
	if err == nil || !strings.Contains(string(output), "belongs to worker mac") {
		t.Fatalf("a token joined as another worker: %v: %s", err, output)
	}
	content, err := os.ReadFile(token)
	if err != nil {
		t.Fatal(err)
	}
	edited := filepath.Join(t.TempDir(), "edited.token")
	if err := os.WriteFile(edited, []byte(strings.TrimSuffix(strings.TrimSpace(string(content)), ".mac")), 0o600); err != nil {
		t.Fatal(err)
	}
	output, err = tesseraCommand(t, "join", "--simulate", "--coordinator", address, "--token-file", edited, "--id", "desk").CombinedOutput()
	if err == nil || !strings.Contains(string(output), "PermissionDenied") {
		t.Fatalf("the coordinator let a token join as another worker: %v: %s", err, output)
	}
	worker := startProcess(t, nil, "join", "--simulate", "--coordinator", address, "--token-file", token)
	awaitWorker(t, address, "mac", "available", func(w *tesserav1.Worker) bool { return w != nil && w.Available })
	listed, err := tesseraCommand(t, "token", "list", "--state-dir", stateOf(address)).Output()
	if err != nil || strings.TrimSpace(string(listed)) != "mac" {
		t.Fatalf("got %q, %v", listed, err)
	}
	if output, err := tesseraCommand(t, "token", "revoke", "--state-dir", stateOf(address), "--id", "mac").CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, output)
	}
	worker.expectExit(t, 1)
	awaitWorker(t, address, "mac", "disconnected", func(w *tesserav1.Worker) bool { return w != nil && !w.Available })
	coordinator.signal(t, syscall.SIGTERM)
	coordinator.expectExit(t, 0)
}

type answered struct {
	status          int
	worker, attempt string
	body            string
	err             error
}

func ask(t *testing.T, address string, tokens int) answered {
	response, err := askAPI(t, address, "simulated", "one two three", tokens, false)
	if err != nil {
		return answered{err: err}
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	return answered{response.StatusCode, response.Header.Get("Tessera-Worker"), response.Header.Get("Tessera-Attempts"), string(body), err}
}

func TestWorkerGivesTheMachineBackAtItsEndTime(t *testing.T) {
	coordinator, address := startCoordinator(t, "127.0.0.1:0")
	const loan = 8 * time.Second
	logs := &syncBuffer{}
	joined := time.Now()
	lent := startProcess(t, logs, "join", "--simulate", "--simulated-output-rate", "50", "--until", loan.String(),
		"--coordinator", address, "--token-file", workerToken(t, address, "lent"), "--id", "lent")
	end := joined.Add(loan)
	worker := awaitWorker(t, address, "lent", "available", func(w *tesserav1.Worker) bool { return w != nil && w.Available })
	if left := time.Duration(worker.Status.GetLeavesInMs()) * time.Millisecond; worker.Status.LeavesInMs == nil || left > loan || left < time.Until(end)-time.Second {
		t.Fatalf("the worker reported %v left of an %v loan", worker.Status.LeavesInMs, loan)
	}

	long := make(chan answered, 1)
	go func() { long <- ask(t, address, 1000) }()
	if short := ask(t, address, 5); short.status != http.StatusOK || short.worker != "lent" {
		t.Fatalf("a short request that fits before the end time was not served by the lent worker: %+v", short)
	}
	lent.expectExit(t, 0)
	returned := time.Since(end)
	t.Logf("the machine was returned %v after its end time", returned.Round(time.Millisecond))
	if returned < 0 || returned > 2*time.Second {
		t.Fatalf("the machine was returned %v after its end time", returned)
	}
	if !strings.Contains(logs.String(), "returned the machine to its owner") {
		t.Fatalf("the worker did not report returning the machine: %s", logs)
	}
	select {
	case got := <-long:
		t.Fatalf("the long request ended before a staying worker joined: %+v", got)
	default:
	}
	home := startProcess(t, nil, "join", "--simulate", "--simulated-output-rate", "5000", "--coordinator", address,
		"--token-file", workerToken(t, address, "home"), "--id", "home")
	if got := <-long; got.status != http.StatusOK || got.worker != "home" || got.attempt != "1" {
		t.Fatalf("the long request was not kept for a worker that stays: %+v", got)
	}
	home.signal(t, syscall.SIGTERM)
	home.expectExit(t, 0)
	coordinator.signal(t, syscall.SIGTERM)
	coordinator.expectExit(t, 0)
}

func TestWorkerAsleepPastItsEndTimeDoesNotReturn(t *testing.T) {
	coordinator, address := startCoordinator(t, "127.0.0.1:0")
	const loan = 6 * time.Second
	joined := time.Now()
	lent := startProcess(t, nil, "join", "--simulate", "--until", loan.String(),
		"--coordinator", address, "--token-file", workerToken(t, address, "lent"), "--id", "lent")
	awaitWorker(t, address, "lent", "available", func(w *tesserav1.Worker) bool { return w != nil && w.Available })
	lent.signal(t, syscall.SIGSTOP)
	awaitWorker(t, address, "lent", "expired", inState(tesserav1.SessionState_SESSION_STATE_EXPIRED))
	time.Sleep(time.Until(joined.Add(loan + time.Second)))
	lent.signal(t, syscall.SIGCONT)
	lent.expectExit(t, 0)
	if worker := awaitWorker(t, address, "lent", "not back", func(*tesserav1.Worker) bool { return true }); worker != nil && worker.State == tesserav1.SessionState_SESSION_STATE_CONNECTED {
		t.Fatalf("a worker woken after its end time joined again: %v", worker)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if response, err := askAPIContext(ctx, t, address, "simulated", "one", 1, false); err == nil {
		response.Body.Close()
		t.Fatalf("a request was answered with %s after the only worker's end time", response.Status)
	}
	coordinator.signal(t, syscall.SIGTERM)
	coordinator.expectExit(t, 0)
}

func TestJoinRefusesAnEndTimeThatHasPassed(t *testing.T) {
	for _, until := range []string{"0s", "-1m", "2000-01-01T00:00:00Z", "noon"} {
		output, err := tesseraCommand(t, "join", "--simulate", "--coordinator", "127.0.0.1:1", "--until", until).CombinedOutput()
		if err == nil || !strings.Contains(string(output), "--until") {
			t.Fatalf("--until %s: %v: %s", until, err, output)
		}
	}
}

func TestOnlyApprovedModelsAreServed(t *testing.T) {
	coordinator, address := startCoordinator(t, "127.0.0.1:0")
	state := stateOf(address)
	model := func(args ...string) string {
		t.Helper()
		output, err := tesseraCommand(t, append([]string{"model"}, append(args, "--state-dir", state)...)...).CombinedOutput()
		if err != nil {
			t.Fatalf("model %v: %v: %s", args, err, output)
		}
		return string(output)
	}
	if listed := model("list"); !strings.Contains(listed, "Any model is accepted") {
		t.Fatalf("got %q", listed)
	}
	file := filepath.Join(t.TempDir(), "other.gguf")
	if err := os.WriteFile(file, []byte("another model"), 0o600); err != nil {
		t.Fatal(err)
	}
	model("approve", file)
	other := fmt.Sprintf("%x", sha256.Sum256([]byte("another model")))
	if listed := model("list"); listed != other+"  other.gguf\n" {
		t.Fatalf("got %q", listed)
	}

	worker := startSimulatedWorker(t, address, "rogue")
	simulated := fmt.Sprintf("%x", sha256.Sum256([]byte("simulated")))
	awaitWorker(t, address, "rogue", "marked unapproved", func(w *tesserav1.Worker) bool {
		return w != nil && w.Available && slices.Equal(w.UnapprovedModels, []string{"simulated@" + simulated})
	})
	if got := ask(t, address, 1); got.status != http.StatusForbidden || !strings.Contains(got.body, "not approved") {
		t.Fatalf("an unapproved model was served: %+v", got)
	}
	status, err := tesseraCommand(t, "status", "--coordinator", address, "--token-file", state+"/admin.token").Output()
	if err != nil || !strings.Contains(string(status), "not approved") {
		t.Fatalf("status does not say why the worker gets no requests: %v: %s", err, status)
	}

	model("approve", "--sha256", strings.ToUpper(simulated), "--name", "simulated")
	eventually(t, "the approval took effect", func() bool { return ask(t, address, 1).status == http.StatusOK })
	model("revoke", "--sha256", simulated)
	eventually(t, "the revocation took effect", func() bool { return ask(t, address, 1).status == http.StatusForbidden })
	for _, args := range [][]string{{"approve"}, {"approve", "--sha256", simulated}, {"approve", "--sha256", "abc", "--name", "x"}, {"revoke"}, {"revoke", "--sha256", simulated}, {"forget"}} {
		if output, err := tesseraCommand(t, append([]string{"model"}, append(args, "--state-dir", state)...)...).CombinedOutput(); err == nil {
			t.Fatalf("model %v succeeded: %s", args, output)
		}
	}
	worker.signal(t, syscall.SIGTERM)
	worker.expectExit(t, 0)
	coordinator.signal(t, syscall.SIGTERM)
	coordinator.expectExit(t, 0)
}

func eventually(t *testing.T, what string, done func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !done() {
		if time.Now().After(deadline) {
			t.Fatalf("%s did not happen", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

type syncBuffer struct {
	mu   sync.Mutex
	text strings.Builder
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.text.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.text.String()
}

func demoBatch(t *testing.T, model string) string {
	t.Helper()
	shared := strings.Repeat("You are reviewing a long shared document. ", 40)
	var text strings.Builder
	for i := range 100 {
		messages := []map[string]string{{"role": "user", "content": fmt.Sprintf("Question %d: name a colour.", i)}}
		if i%3 == 0 {
			messages = append([]map[string]string{{"role": "system", "content": shared}}, messages...)
		}
		body := map[string]any{"model": model, "messages": messages, "max_tokens": 4 + (i*7)%40, "temperature": 0}
		line, err := json.Marshal(map[string]any{"custom_id": fmt.Sprintf("demo-%03d", i), "method": "POST", "url": "/v1/chat/completions", "body": body})
		if err != nil {
			t.Fatal(err)
		}
		text.Write(append(line, '\n'))
	}
	path := filepath.Join(t.TempDir(), "demo.jsonl")
	if err := os.WriteFile(path, []byte(text.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func readOutcomes(t *testing.T, path string) map[string][]map[string]any {
	t.Helper()
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	outcomes := map[string][]map[string]any{}
	for _, line := range strings.Split(strings.TrimSpace(string(content)), "\n") {
		var outcome map[string]any
		if err := json.Unmarshal([]byte(line), &outcome); err != nil {
			t.Fatalf("damaged result line %q: %v", line, err)
		}
		id := outcome["custom_id"].(string)
		outcomes[id] = append(outcomes[id], outcome)
	}
	return outcomes
}

func TestBatchSurvivesLosingAWorker(t *testing.T) {
	coordinator, address := startCoordinator(t, "127.0.0.1:0")
	join := func(id string) *process {
		p := startProcess(t, nil, "join", "--simulate", "--simulated-output-rate", "100", "--slots", "2", "--coordinator", address,
			"--token-file", workerToken(t, address, id), "--id", id)
		awaitWorker(t, address, id, "available", func(w *tesserav1.Worker) bool { return w != nil && w.Available })
		return p
	}
	doomed, survivor := join("doomed"), join("survivor")
	input, output := demoBatch(t, "simulated"), filepath.Join(t.TempDir(), "results.jsonl")
	api, _ := apiAddresses.Load(address)
	report := &syncBuffer{}
	run := tesseraCommand(t, "batch", "--input", input, "--output", output, "--api", "http://"+api.(string), "--api-key-file", stateOf(address)+"/api.key")
	run.Stdout, run.Stderr = report, report
	if err := run.Start(); err != nil {
		t.Fatal(err)
	}
	finished := make(chan error, 1)
	go func() { finished <- run.Wait() }()

	awaitWorker(t, address, "doomed", "busy", func(w *tesserav1.Worker) bool { return w != nil && w.ReservedSlots > 0 })
	doomed.signal(t, syscall.SIGKILL)
	replacement := join("replacement")
	if err := <-finished; err != nil {
		t.Fatalf("batch failed: %v\n%s", err, report)
	}

	outcomes := readOutcomes(t, output)
	retried, byWorker := 0, map[string]int{}
	for i := range 100 {
		id := fmt.Sprintf("demo-%03d", i)
		lines := outcomes[id]
		if len(lines) != 1 {
			t.Fatalf("%s has %d outcomes", id, len(lines))
		}
		response, _ := lines[0]["response"].(map[string]any)
		if response == nil || response["status_code"].(float64) != 200 {
			t.Fatalf("%s was not answered: %v", id, lines[0])
		}
		if digest, _ := response["model_sha256"].(string); digest == "" {
			t.Fatalf("%s does not say which model file answered: %v", id, lines[0])
		}
		byWorker[response["worker"].(string)]++
		if response["attempts"].(float64) > 1 || lines[0]["tries"].(float64) > 1 {
			retried++
		}
	}
	if len(outcomes) != 100 || retried == 0 || byWorker["replacement"] == 0 {
		t.Fatalf("%d IDs, %d retried, answered by %v", len(outcomes), retried, byWorker)
	}
	if !strings.Contains(report.String(), "Every request has exactly one answer.") ||
		!strings.Contains(report.String(), fmt.Sprintf("Moved to another worker after one failed: %d.", movedByCoordinator(outcomes))) {
		t.Fatalf("report: %s", report)
	}
	t.Logf("answered by %v, %d moved after the loss\n%s", byWorker, retried, report)

	again, err := tesseraCommand(t, "batch", "--input", input, "--output", output, "--api", "http://"+api.(string), "--api-key-file", stateOf(address)+"/api.key").CombinedOutput()
	if err != nil || !strings.Contains(string(again), "0 answered now, 100 already answered earlier") {
		t.Fatalf("rerun: %v: %s", err, again)
	}
	if lines := len(strings.Split(strings.TrimSpace(func() string { b, _ := os.ReadFile(output); return string(b) }()), "\n")); lines != 100 {
		t.Fatalf("the rerun added lines: %d", lines)
	}
	for _, p := range []*process{survivor, replacement, coordinator} {
		p.signal(t, syscall.SIGTERM)
		p.expectExit(t, 0)
	}
}

func TestBatchResumesAfterItIsKilled(t *testing.T) {
	coordinator, address := startCoordinator(t, "127.0.0.1:0")
	worker := startProcess(t, nil, "join", "--simulate", "--simulated-output-rate", "400", "--slots", "2", "--coordinator", address,
		"--token-file", workerToken(t, address, "mac"), "--id", "mac")
	awaitWorker(t, address, "mac", "available", func(w *tesserav1.Worker) bool { return w != nil && w.Available })
	api, _ := apiAddresses.Load(address)
	input, output := demoBatch(t, "simulated"), filepath.Join(t.TempDir(), "results.jsonl")
	command := func(input, output string) *exec.Cmd {
		return tesseraCommand(t, "batch", "--input", input, "--output", output, "--api", "http://"+api.(string), "--api-key-file", stateOf(address)+"/api.key")
	}
	saved := func(path string) []byte {
		content, err := os.ReadFile(path)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
		return content
	}
	for _, kill := range []int{5, 30, 60} {
		run := command(input, output)
		if err := run.Start(); err != nil {
			t.Fatal(err)
		}
		eventually(t, fmt.Sprintf("%d saved answers", kill), func() bool { return bytes.Count(saved(output), []byte("\n")) >= kill })
		if kill == 5 {
			if second, err := command(input, output).CombinedOutput(); err == nil || !strings.Contains(string(second), "another batch is writing") {
				t.Fatalf("a second batch on the same results: %v: %s", err, second)
			}
		}
		if err := run.Process.Kill(); err != nil {
			t.Fatal(err)
		}
		run.Wait()
		content := saved(output)
		if err := os.WriteFile(output, content[:len(content)-1-kill], 0o600); err != nil {
			t.Fatal(err)
		}
	}
	report, err := command(input, output).CombinedOutput()
	if err != nil || !strings.Contains(string(report), "Every request has exactly one answer.") || !strings.Contains(string(report), "cut short") {
		t.Fatalf("resume: %v: %s", err, report)
	}
	outcomes := readOutcomes(t, output)
	for id, lines := range outcomes {
		if len(lines) != 1 || lines[0]["response"] == nil {
			t.Fatalf("%s: %v", id, lines)
		}
	}
	if len(outcomes) != 100 {
		t.Fatalf("%d of 100 requests have an answer", len(outcomes))
	}

	changed := filepath.Join(t.TempDir(), "changed.jsonl")
	if err := os.WriteFile(changed, bytes.Replace(saved(input), []byte("Question 41:"), []byte("Question 14:"), 1), 0o600); err != nil {
		t.Fatal(err)
	}
	before := saved(output)
	if report, err := command(changed, output).CombinedOutput(); err == nil || !strings.Contains(string(report), "changed after they were answered (demo-041)") {
		t.Fatalf("a changed request: %v: %s", err, report)
	}
	if !bytes.Equal(before, saved(output)) {
		t.Fatal("a refused batch changed the results")
	}
	if report, err := command(changed, filepath.Join(t.TempDir(), "other.jsonl")).CombinedOutput(); err != nil || !strings.Contains(string(report), "100 answered now") || !strings.Contains(string(report), ", 0 answers came back from an earlier try") {
		t.Fatalf("another batch with the same IDs: %v: %s", err, report)
	}
	for _, p := range []*process{worker, coordinator} {
		p.signal(t, syscall.SIGTERM)
		p.expectExit(t, 0)
	}
}

func movedByCoordinator(outcomes map[string][]map[string]any) int {
	moved := 0
	for _, lines := range outcomes {
		if response, _ := lines[len(lines)-1]["response"].(map[string]any); response != nil && response["attempts"].(float64) > 1 {
			moved++
		}
	}
	return moved
}

func TestWorkerReportsRestSlots(t *testing.T) {
	coordinator, address := startCoordinator(t, "127.0.0.1:0")
	worker := startProcess(t, nil, "join", "--simulate", "--slots", "2", "--rest-slots", "1", "--coordinator", address,
		"--token-file", workerToken(t, address, "desk"), "--id", "desk")
	got := awaitWorker(t, address, "desk", "available", func(worker *tesserav1.Worker) bool { return worker != nil && worker.Available })
	if got.Status.TotalSlots != 3 || got.Status.RestSlots != 1 {
		t.Fatalf("the worker reported %d slots with %d rest slots, want 3 and 1", got.Status.TotalSlots, got.Status.RestSlots)
	}
	output, err := tesseraCommand(t, "status", "--coordinator", address, "--token-file", stateOf(address)+"/admin.token").CombinedOutput()
	if err != nil || !strings.Contains(string(output), "3 of 3 free, 1 kept for conversations") {
		t.Fatalf("status said %s (%v)", output, err)
	}
	worker.signal(t, syscall.SIGTERM)
	worker.expectExit(t, 0)
	coordinator.signal(t, syscall.SIGTERM)
	coordinator.expectExit(t, 0)
}
