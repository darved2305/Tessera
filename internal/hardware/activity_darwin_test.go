package hardware

import (
	"os"
	"testing"
	"time"
)

func TestActivityIsReadable(t *testing.T) {
	if _, err := ReadIdleTime(t.Context()); err != nil {
		t.Fatal(err)
	}
	used, err := ReadOtherCPU(t.Context(), time.Second, []int{os.Getpid()})
	if err != nil || used < 0 || used > 100 {
		t.Fatalf("got %v, %v", used, err)
	}
}

func TestOwnWorkIsNotCounted(t *testing.T) {
	own, err := processorTime(t.Context(), []int{os.Getpid()})
	if err != nil {
		t.Fatal(err)
	}
	for end := time.Now().Add(300 * time.Millisecond); time.Now().Before(end); {
	}
	after, err := processorTime(t.Context(), []int{os.Getpid()})
	if err != nil || after-own < 100*time.Millisecond {
		t.Fatalf("300 ms of work were counted as %v, %v", after-own, err)
	}
	if gone, err := processorTime(t.Context(), []int{1 << 22}); err != nil || gone != 0 {
		t.Fatalf("a process that ended used %v, %v", gone, err)
	}
}

func TestParseActivity(t *testing.T) {
	if got, err := parseIdleTime([]byte("+-o IOHIDSystem\n  {\n      \"HIDIdleTime\" = 23219032750\n  }\n")); err != nil || got != 23219032750*time.Nanosecond {
		t.Errorf("got %v, %v", got, err)
	}
	for _, text := range []string{"", `"HIDIdleTime" = -1`, `"HIDIdleTime" = soon`} {
		if got, err := parseIdleTime([]byte(text)); err == nil {
			t.Errorf("%q was read as %v", text, got)
		}
	}
	table := "      cpu    load average\n us sy id   1m   5m   15m\n  9  9 82  2.3 3.4 3.4\n  5  3 92  2.3 3.4 3.4\n"
	if got, err := parseProcessorUse([]byte(table)); err != nil || got != 8 {
		t.Errorf("got %v, %v", got, err)
	}
	for _, text := range []string{"", "a\nb\nc\nd", " cpu\n us sy id\n 1 2 97\n 1 2", " cpu\n us sy id\n 1 2 97\n 1 2 300"} {
		if got, err := parseProcessorUse([]byte(text)); err == nil {
			t.Errorf("%q was read as %v", text, got)
		}
	}
	for text, want := range map[string]time.Duration{"0:00.05": 50 * time.Millisecond, "12:30.50": 750500 * time.Millisecond, "1:00:01.00": 3601 * time.Second} {
		if got, err := parseProcessorTime(text); err != nil || got != want {
			t.Errorf("%q: got %v, %v", text, got, err)
		}
	}
}

func TestOwnWorkIsSubtracted(t *testing.T) {
	for _, test := range []struct {
		busy float64
		own  time.Duration
		want float64
	}{{60, 10 * time.Second, 40}, {60, 0, 60}, {10, 10 * time.Second, 0}, {60, -time.Second, 60}} {
		if got := withoutOwn(test.busy, test.own, 5*time.Second, 10); got != test.want {
			t.Errorf("%v%% busy with %v of own work: got %v, want %v", test.busy, test.own, got, test.want)
		}
	}
}
