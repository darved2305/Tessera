package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
)

func TestSavedBatchSurvivesCoordinatorCrashes(t *testing.T) {
	coordinator, address := startCoordinator(t, "127.0.0.1:0")
	worker := startProcess(t, nil, "join", "--simulate", "--simulated-output-rate", "200", "--slots", "3", "--coordinator", address,
		"--token-file", workerToken(t, address, "mac"), "--id", "mac")
	awaitWorker(t, address, "mac", "available", func(w *tesserav1.Worker) bool { return w != nil && w.Available })
	input := demoBatch(t, "simulated")
	run := func(args ...string) (string, error) {
		api, _ := apiAddresses.Load(address)
		out, err := tesseraCommand(t, append(append([]string{"batch"}, args...), "--api", "http://"+api.(string), "--api-key-file", stateOf(address)+"/api.key")...).CombinedOutput()
		return string(out), err
	}
	out, err := run("submit", "--input", input)
	if err != nil || !strings.Contains(out, "is saved on the coordinator with 100 requests") {
		t.Fatalf("%v: %s", err, out)
	}
	id := strings.Fields(out)[1]
	output := filepath.Join(t.TempDir(), "results.jsonl")
	for crash := range 3 {
		eventually(t, "progress", func() bool {
			status, _ := run("status", "--id", id)
			var answered int
			fmt.Sscanf(strings.SplitN(status, ": ", 2)[len(strings.SplitN(status, ": ", 2))-1], "%d answered", &answered)
			return answered > 15*(crash+1) || strings.Contains(status, " is finished")
		})
		coordinator.signal(t, syscall.SIGKILL)
		coordinator.expectExit(t, -1)
		coordinator, _ = startCoordinator(t, address)
		if crash == 1 {
			if out, err := run("fetch", "--id", id, "--output", output); err != nil {
				t.Fatalf("%v: %s", err, out)
			}
			content, _ := os.ReadFile(output)
			os.WriteFile(output, content[:len(content)-7], 0o600)
		}
	}
	if again, err := run("submit", "--input", input); err != nil || !strings.Contains(again, "already handed over as batch "+id) {
		t.Fatalf("a repeated submission: %v: %s", err, again)
	}
	out, err = run("fetch", "--id", id, "--output", output, "--wait", "--every", "50ms")
	if err != nil || !strings.Contains(out, "is finished: 100 answered, 0 failed") || !strings.Contains(out, "has 100 answers") {
		t.Fatalf("%v: %s", err, out)
	}
	outcomes := readOutcomes(t, output)
	for i := range 100 {
		lines := outcomes[fmt.Sprintf("demo-%03d", i)]
		if len(lines) != 1 || lines[0]["run"] != id || lines[0]["response"].(map[string]any)["status_code"].(float64) != 200 {
			t.Fatalf("demo-%03d: %v", i, lines)
		}
	}
	if out, err := run("fetch", "--id", "WRONG", "--output", output); err == nil || !strings.Contains(out, "no batch has this ID") {
		t.Fatalf("%v: %s", err, out)
	}
	other := filepath.Join(t.TempDir(), "other.jsonl")
	os.WriteFile(other, []byte(`{"custom_id":"x","run":"another"}`+"\n"), 0o600)
	if out, err := run("fetch", "--id", id, "--output", other); err == nil || !strings.Contains(out, "not from batch") {
		t.Fatalf("%v: %s", err, out)
	}
	listed, err := run("list")
	if err != nil || !strings.Contains(listed, id) || !strings.Contains(listed, "finished") {
		t.Fatalf("%v: %s", err, listed)
	}
	var check []byte
	check, _ = json.Marshal(outcomes)
	if strings.Contains(string(check), `"error"`) {
		t.Fatal("an answer is an error")
	}
	for _, p := range []*process{worker, coordinator} {
		p.signal(t, syscall.SIGTERM)
		p.expectExit(t, 0)
	}
}

func TestFreshCoordinatorStarts(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "never-used")
	p := startProcess(t, nil, "serve", "--state-dir", directory, "--listen", "127.0.0.1:0", "--api-listen", "127.0.0.1:0")
	eventually(t, "the API key", func() bool { _, err := os.Stat(filepath.Join(directory, "api.key")); return err == nil })
	p.signal(t, syscall.SIGTERM)
	p.expectExit(t, 0)
}
