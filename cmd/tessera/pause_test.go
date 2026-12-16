package main

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
)

type lentComputer struct {
	id, state, script string
	worker            *process
	start             func() *process
}

func lendComputer(t *testing.T, address, id string, flags ...string) *lentComputer {
	t.Helper()
	l := &lentComputer{id: id, state: t.TempDir(), script: t.TempDir()}
	engine := filepath.Join(l.script, "engine-"+id)
	model := filepath.Join(l.script, "scripted.gguf")
	if err := os.WriteFile(engine, fmt.Appendf(nil, "#!/bin/sh\n%s='%s' exec '%s' \"$@\"\n", scriptedEngine, l.script, os.Args[0]), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(model, []byte("weights"), 0o600); err != nil {
		t.Fatal(err)
	}
	token := workerToken(t, address, id)
	l.start = func() *process {
		return startProcess(t, nil, append([]string{"join", "--coordinator", address, "--token-file", token, "--id", id, "--state-dir", l.state,
			"--engine", engine, "--model", model, "--context", strconv.Itoa(scriptedContext)}, flags...)...)
	}
	l.worker = l.start()
	return l
}

func (l *lentComputer) engines(t *testing.T) int {
	t.Helper()
	output, err := exec.Command("pgrep", "-f", "--", "--model "+filepath.Join(l.script, "scripted.gguf")+" --host").Output()
	if err != nil && len(output) > 0 {
		t.Fatal(err)
	}
	return len(strings.Fields(string(output)))
}

func (l *lentComputer) play(t *testing.T, play script) {
	t.Helper()
	encoded, err := json.Marshal(play)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(l.script, "script.json"), encoded, 0o600); err != nil {
		t.Fatal(err)
	}
}

func (l *lentComputer) tell(t *testing.T, command string, flags ...string) string {
	t.Helper()
	output, err := tesseraCommand(t, append([]string{command, "--state-dir", l.state}, flags...)...).CombinedOutput()
	if err != nil {
		t.Fatalf("%s: %v: %s", command, err, output)
	}
	return string(output)
}

func free(worker *tesserav1.Worker) bool { return worker != nil && worker.Available }

func held(worker *tesserav1.Worker) bool {
	return worker != nil && worker.Status.Paused && !worker.Available && worker.State == connectedState
}

const connectedState = tesserav1.SessionState_SESSION_STATE_CONNECTED

func TestPauseStopsTheEngineAndMovesItsWork(t *testing.T) {
	_, address := startCoordinator(t, "127.0.0.1:0")
	mine := lendComputer(t, address, "mine")
	awaitWorker(t, address, "mine", "available", free)
	mine.play(t, script{Hang: true, Stuck: true})
	type outcome struct {
		conversation
		err error
	}
	results := make(chan outcome, 1)
	go func() {
		response, err := askAPI(t, address, "scripted.gguf", "hello", 20, true)
		if err != nil {
			results <- outcome{err: err}
			return
		}
		results <- outcome{conversation: readConversation(t, response)}
	}()
	awaitWorker(t, address, "mine", "busy", func(worker *tesserav1.Worker) bool {
		return worker != nil && worker.ReservedSlots == 1 && worker.Status.GetBusySlots() == 1
	})
	other := lendComputer(t, address, "other")
	awaitWorker(t, address, "other", "available", free)

	began := time.Now()
	if said := mine.tell(t, "pause"); !strings.Contains(said, "mine stopped") {
		t.Fatalf("got %q", said)
	}
	if took := time.Since(began); took > 3*time.Second {
		t.Errorf("a stuck engine held the computer for %v", took)
	}
	if left := mine.engines(t); left != 0 {
		t.Fatalf("%d engine processes are left after the pause", left)
	}
	got := <-results
	if got.err != nil || got.text != "ok" || !got.done || got.header.Get("Tessera-Worker") != "other" || got.header.Get("Tessera-Attempts") != "1" {
		t.Fatalf("got %+v", got)
	}
	awaitWorker(t, address, "mine", "paused", held)
	if other.engines(t) == 0 {
		t.Fatal("pausing one computer stopped the other")
	}

	mine.worker.signal(t, syscall.SIGKILL)
	mine.worker.expectExit(t, -1)
	if said := mine.tell(t, "pause", "--until", "90m"); !strings.Contains(said, "No worker is running") {
		t.Fatalf("got %q", said)
	}
	mine.worker = mine.start()
	awaitWorker(t, address, "mine", "still paused after a restart", held)
	if mine.engines(t) != 0 {
		t.Fatal("a paused computer loaded its model at startup")
	}

	mine.play(t, script{Events: []string{chatEvent(`{"content":"back"}`, "")}})
	if said := mine.tell(t, "resume"); !strings.Contains(said, "Lending again") {
		t.Fatalf("got %q", said)
	}
	awaitWorker(t, address, "mine", "available again", free)
	if said := mine.tell(t, "resume"); !strings.Contains(said, "was not paused") {
		t.Fatalf("got %q", said)
	}
	mine.tell(t, "pause")
	mine.worker.signal(t, syscall.SIGTERM)
	mine.worker.expectExit(t, 0)
	other.worker.signal(t, syscall.SIGTERM)
	other.worker.expectExit(t, 0)
}

func TestPauseWhileTheModelIsLoading(t *testing.T) {
	_, address := startCoordinator(t, "127.0.0.1:0")
	t.Setenv("SCRIPTED_LOAD_TIME", "10s")
	mine := lendComputer(t, address, "mine")
	for end := time.Now().Add(10 * time.Second); mine.engines(t) == 0; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("the engine did not start")
		}
	}
	mine.tell(t, "pause")
	if left := mine.engines(t); left != 0 {
		t.Fatalf("%d engine processes are left after the pause", left)
	}
	awaitWorker(t, address, "mine", "paused", held)
}

func TestPauseRefusesBadInput(t *testing.T) {
	for _, args := range [][]string{
		{"pause", "--state-dir", "/does/not/exist"},
		{"pause", "--state-dir", t.TempDir(), "--until", "noon"},
		{"pause", "--state-dir", t.TempDir(), "30m"},
		{"pause", "--state-dir", t.TempDir(), "--wait-ms", "0"},
		{"resume", "--state-dir", "/does/not/exist"},
		{"join", "--simulate", "--when-idle", "soon"},
		{"join", "--simulate", "--when-idle", "0s"},
	} {
		if output, err := tesseraCommand(t, args...).CombinedOutput(); err == nil {
			t.Errorf("%v was accepted: %s", args, output)
		}
	}
}

func TestPauseWritesOnlyContinuedConversations(t *testing.T) {
	_, address := startCoordinator(t, "127.0.0.1:0")
	settings := filepath.Join(t.TempDir(), "tessera.json")
	if err := os.WriteFile(settings, []byte(`{"memory":{"min_saving_ms":0,"min_free_mb":0}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	mine := lendComputer(t, address, "mine", "--config", settings)
	awaitWorker(t, address, "mine", "available", free)
	mine.play(t, script{Events: []string{chatEvent(`{"content":"ok"}`, "")}})
	saved := func() int {
		t.Helper()
		names, err := filepath.Glob(filepath.Join(mine.script, "asked-*.json"))
		if err != nil {
			t.Fatal(err)
		}
		count := 0
		for _, name := range names {
			content, err := os.ReadFile(name)
			if err != nil {
				t.Fatal(err)
			}
			if strings.HasPrefix(string(content), "/slots/") {
				count++
			}
		}
		return count
	}
	ask := func(messages string) {
		t.Helper()
		response, err := sendChat(t.Context(), t, address, `{"model":"scripted.gguf","max_tokens":5,"messages":[`+messages+`]}`)
		if err != nil {
			t.Fatal(err)
		}
		if got := readConversation(t, response); got.status != 200 {
			t.Fatalf("got %+v", got)
		}
	}
	first := `{"role":"user","content":"hello"}`
	ask(first)
	mine.tell(t, "pause")
	if count := saved(); count != 0 {
		t.Fatalf("a single request was written to disk %d times", count)
	}
	mine.tell(t, "resume")
	awaitWorker(t, address, "mine", "available again", free)
	ask(first)
	ask(first + `,{"role":"assistant","content":"ok"},{"role":"user","content":"and now?"}`)
	mine.tell(t, "pause")
	if count := saved(); count != 1 {
		t.Fatalf("a continued conversation was written %d times", count)
	}
}
