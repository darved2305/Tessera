package owner

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestDecisionsOverTime(t *testing.T) {
	const idleAfter = 5 * time.Minute
	calm := func(idle time.Duration) Reading {
		return Reading{Known: true, Idle: idle, OtherCPUPercent: 5, AvailableBytes: 10, NeededBytes: 5}
	}
	with := func(reading Reading, change func(*Reading)) Reading {
		change(&reading)
		return reading
	}
	type step struct {
		at      time.Duration
		reading Reading
		want    Reason
	}
	for name, steps := range map[string][]step{
		"waits for the whole idle time": {
			{0, calm(time.Second), InUse},
			{idleAfter - 2*time.Second, calm(idleAfter - time.Second), InUse},
			{idleAfter - time.Second, calm(idleAfter), Lending},
		},
		"one input takes the computer back for the whole idle time": {
			{0, calm(time.Hour), Lending},
			{time.Minute, calm(0), InUse},
			{time.Minute + idleAfter - time.Second, calm(idleAfter - time.Second), InUse},
			{time.Minute + idleAfter, calm(idleAfter), Lending},
		},
		"a build without input counts as use": {
			{0, calm(time.Hour), Lending},
			{time.Minute, with(calm(time.Hour), func(r *Reading) { r.OtherCPUPercent = 25 }), Busy},
			{2 * time.Minute, calm(time.Hour), Busy},
			{time.Minute + idleAfter, calm(time.Hour), Lending},
		},
		"use just below the limit does not": {
			{0, with(calm(time.Hour), func(r *Reading) { r.OtherCPUPercent = 24.9 }), Lending},
		},
		"critical memory pressure takes it back": {
			{0, calm(time.Hour), Lending},
			{time.Minute, with(calm(time.Hour), func(r *Reading) { r.MemoryCritical = true }), MemoryLow},
			{2 * time.Minute, calm(time.Hour), MemoryLow},
			{time.Minute + idleAfter, calm(time.Hour), Lending},
		},
		"a model that does not fit is not loaded but a loaded one stays": {
			{0, with(calm(time.Hour), func(r *Reading) { r.AvailableBytes = 4 }), MemoryLow},
			{time.Second, calm(time.Hour), Lending},
			{2 * time.Second, with(calm(time.Hour), func(r *Reading) { r.AvailableBytes = 1 }), Lending},
		},
		"nothing is lent before the first measurement": {
			{0, Reading{Idle: time.Hour}, Starting},
			{time.Second, calm(time.Hour), Lending},
		},
		"failed readings count as use": {
			{0, calm(time.Hour), Lending},
			{time.Second, with(calm(time.Hour), func(r *Reading) { r.Failed = true }), Unreadable},
			{time.Minute, calm(time.Hour), Unreadable},
			{time.Second + idleAfter, calm(time.Hour), Lending},
		},
		"a request to pause wins over everything": {
			{0, calm(time.Hour), Lending},
			{time.Second, with(calm(time.Hour), func(r *Reading) { r.Asked = true }), Asked},
			{2 * time.Second, calm(time.Hour), Lending},
		},
	} {
		t.Run(name, func(t *testing.T) {
			judge := NewJudge(Rules{IdleAfter: idleAfter, BusyCPUPercent: 25})
			start := time.Now()
			for _, step := range steps {
				if got := judge.Decide(start.Add(step.at), step.reading); got != step.want {
					t.Fatalf("after %v: got %q, want %q", step.at, got, step.want)
				}
			}
		})
	}
}

func TestWithoutRulesOnlyAPauseCounts(t *testing.T) {
	judge := NewJudge(Rules{BusyCPUPercent: 25})
	if got := judge.Decide(time.Now(), Reading{MemoryCritical: true, OtherCPUPercent: 100, Failed: true, NeededBytes: 1}); got != Lending {
		t.Fatalf("got %q", got)
	}
	if got := judge.Decide(time.Now(), Reading{Asked: true}); got != Asked {
		t.Fatalf("got %q", got)
	}
}

func TestPauseFile(t *testing.T) {
	directory := t.TempDir()
	now := time.Now()
	if pause, err := ReadPause(directory, now); pause != nil || err != nil {
		t.Fatalf("got %v, %v without a file", pause, err)
	}
	written, err := WritePause(directory, now.Add(time.Hour).Round(0))
	if err != nil {
		t.Fatal(err)
	}
	if pause, err := ReadPause(directory, now); err != nil || pause == nil || pause.ID != written.ID {
		t.Fatalf("got %v, %v", pause, err)
	}
	if pause, err := ReadPause(directory, now.Add(time.Hour)); pause != nil || err != nil {
		t.Fatalf("the pause did not end: %v, %v", pause, err)
	}
	forever, err := WritePause(directory, time.Time{})
	if err != nil || forever.ID == written.ID {
		t.Fatalf("got %v, %v", forever, err)
	}
	if pause, err := ReadPause(directory, now.AddDate(50, 0, 0)); pause == nil || err != nil {
		t.Fatalf("a pause without an end stopped: %v", err)
	}
	for want := range 2 {
		if removed, err := RemovePause(directory); err != nil || removed != (want == 0) {
			t.Fatalf("got %v, %v", removed, err)
		}
	}
	files, err := os.ReadDir(directory)
	if err != nil || len(files) != 0 {
		t.Fatalf("left %v, %v", files, err)
	}
}

func TestDamagedPauseStillPauses(t *testing.T) {
	for name, content := range map[string]string{
		"empty": "", "cut short": `{"id":"A","unt`, "wrong type": `{"id":1}`, "bad time": `{"id":"A","until":"noon"}`, "huge": strings.Repeat(" ", maxPauseBytes) + "{}",
	} {
		directory := t.TempDir()
		if err := os.WriteFile(filepath.Join(directory, pauseFile), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		if pause, err := ReadPause(directory, time.Now()); pause == nil || err == nil {
			t.Errorf("%s: got %v, %v", name, pause, err)
		}
	}
	directory := t.TempDir()
	path := filepath.Join(directory, pauseFile)
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatal(err)
	}
	if pause, err := ReadPause(directory, time.Now()); pause == nil || err == nil {
		t.Errorf("a folder in its place: got %v, %v", pause, err)
	}
}

func TestOnlyRunningWorkersAreReported(t *testing.T) {
	directory := t.TempDir()
	if reports, err := RunningWorkers(directory); err != nil || len(reports) != 0 {
		t.Fatalf("got %v, %v", reports, err)
	}
	first, second := NewReporter(directory, "a"), NewReporter(directory, "b")
	report := Report{Pause: "P", Reason: Asked, Running: 2, Loaded: true}
	for _, reporter := range []*Reporter{first, second} {
		if err := reporter.Write(report); err != nil {
			t.Fatal(err)
		}
	}
	if err := NewReporter(directory, "a").Write(report); err == nil {
		t.Fatal("two processes reported as the same worker")
	}
	report.Worker = "a"
	if reports, err := RunningWorkers(directory); err != nil || len(reports) != 2 || reports[0] != report {
		t.Fatalf("got %+v, %v", reports, err)
	}
	first.Close()
	if err := second.lock.Close(); err != nil {
		t.Fatal(err)
	}
	if reports, err := RunningWorkers(directory); err != nil || len(reports) != 0 {
		t.Fatalf("a worker that ended is still listed: %+v, %v", reports, err)
	}
}
