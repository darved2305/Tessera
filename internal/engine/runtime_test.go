package engine

import (
	"context"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestParseDevices(t *testing.T) {
	for name, test := range map[string]struct {
		output  string
		devices []Device
		backend string
	}{
		"metal": {
			"Available devices:\n  BLAS: Accelerate (0 MiB, 0 MiB free)\n  MTL0: Apple M6 (12124 MiB, 12123 MiB free)\n",
			[]Device{{ID: "BLAS", Name: "Accelerate"}, {ID: "MTL0", Name: "Apple M6", MemoryBytes: 12124 << 20}},
			"metal",
		},
		"cuda": {
			"Available devices:\n  CUDA0: NVIDIA GeForce RTX 4070 (12282 MiB, 11053 MiB free)\n",
			[]Device{{ID: "CUDA0", Name: "NVIDIA GeForce RTX 4070", MemoryBytes: 12282 << 20}},
			"cuda",
		},
		"none": {"Available devices:\n", nil, "cpu"},
	} {
		t.Run(name, func(t *testing.T) {
			devices := parseDevices(test.output)
			if !slices.Equal(devices, test.devices) {
				t.Fatalf("got %+v, want %+v", devices, test.devices)
			}
			if backend := preferredBackend(devices); backend != test.backend {
				t.Fatalf("got backend %q, want %q", backend, test.backend)
			}
		})
	}
}

func TestDiscoverStopsWaitingForHungEngine(t *testing.T) {
	binary := fakeModel(t, "#!/bin/sh\nsleep 60\n")
	if err := os.Chmod(binary, 0o700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	started := time.Now()
	if _, err := Discover(ctx, binary); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want a deadline error", err)
	}
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Fatalf("gave up after %v", elapsed)
	}
}

func TestVerifyModel(t *testing.T) {
	path := fakeModel(t, "abc")
	const digest = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
	if got, err := VerifyModel(t.Context(), path, digest); err != nil || got != digest {
		t.Fatalf("got %q, %v", got, err)
	}
	if _, err := VerifyModel(t.Context(), path, strings.Repeat("0", 64)); err == nil {
		t.Fatal("mismatched digest was accepted")
	}
}
