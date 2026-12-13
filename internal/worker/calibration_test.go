package worker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"
)

func calibration(directory string) Calibration {
	return Calibration{Directory: directory, MaxPromptWords: 200, MaxOutputTokens: 24, Target: 2 * time.Second, Timeout: 10 * time.Second}
}

func TestCalibrationFitsTheMachine(t *testing.T) {
	for name, speed := range map[string]Simulation{"fast": {5000, 100}, "slow": {20, 10}} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				started := time.Now()
				measured, err := calibration("").run(t.Context(), speed, name, 4)
				if err != nil || len(measured.Speeds) != 2 || measured.Speeds[1].Concurrency != 4 || measured.TokensPerByte <= 0 {
					t.Fatalf("got %+v, %v", measured, err)
				}
				if got := measured.Speeds[0]; got.PromptTokensPerSecond != speed.PromptTokensPerSecond || got.GenerationTokensPerSecond != speed.GenerationTokensPerSecond {
					t.Fatalf("got %v", got)
				}
				if elapsed := time.Since(started); elapsed > 5*time.Second {
					t.Fatalf("calibration took %v", elapsed)
				}
			})
		})
	}
}

func TestCalibrationIsReusedOnlyForTheSameSetup(t *testing.T) {
	directory := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		took := func(identity string, slots int) time.Duration {
			started := time.Now()
			if _, err := calibration(directory).run(t.Context(), Simulation{100, 10}, identity, slots); err != nil {
				t.Fatal(err)
			}
			return time.Since(started)
		}
		if took("a", 1) == 0 || took("a", 1) != 0 {
			t.Fatal("a restart measured the same setup again")
		}
		if took("a", 2) == 0 || took("b", 2) == 0 {
			t.Fatal("a different setup reused an old measurement")
		}
		if err := os.WriteFile(filepath.Join(directory, resultFile), []byte(`{"identity":"b with 2 slots","speeds":[null],"tokens_per_byte":1}`), 0o600); err != nil {
			t.Fatal(err)
		}
		if took("b", 2) == 0 {
			t.Fatal("a damaged measurement was trusted")
		}
	})
}

func TestStuckCalibrationDoesNotBlockJoining(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started := time.Now()
		measured, err := calibration(t.TempDir()).run(t.Context(), Simulation{0.1, 0.1}, "stuck", 1)
		if err != nil || len(measured.Speeds) != 0 || time.Since(started) != 10*time.Second {
			t.Fatalf("got %+v, %v after %v", measured, err, time.Since(started))
		}
		cancelled, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := calibration("").run(cancelled, Simulation{1, 1}, "x", 1); !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v", err)
		}
	})
}
