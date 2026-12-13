package hardware

import (
	"os"
	"runtime"
	"testing"
)

func TestDetectReportsThisMachine(t *testing.T) {
	info, err := Detect(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if info.OS != runtime.GOOS || info.Architecture != runtime.GOARCH || info.CPU.LogicalCores != runtime.NumCPU() {
		t.Fatalf("unexpected platform: %+v", info)
	}
	if info.Memory.TotalBytes == 0 {
		t.Fatal("total memory is missing")
	}
	if available := info.Memory.AvailableBytes; available != nil && *available > info.Memory.TotalBytes {
		t.Fatalf("available memory %d exceeds total %d", *available, info.Memory.TotalBytes)
	}
	tierCores := 0
	for _, tier := range info.CPU.Tiers {
		tierCores += tier.Cores
	}
	if len(info.CPU.Tiers) > 0 && tierCores != info.CPU.PhysicalCores {
		t.Fatalf("core tiers add up to %d of %d physical cores", tierCores, info.CPU.PhysicalCores)
	}
}

func TestReadProcessMemory(t *testing.T) {
	memory, err := ReadProcessMemory(t.Context(), os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	if memory.ResidentBytes < 1<<20 {
		t.Fatalf("implausible resident memory %d", memory.ResidentBytes)
	}
}

func TestProcBytes(t *testing.T) {
	content := []byte("MemTotal:       16384000 kB\nMemAvailable:    8192000 kB\nHugePages_Total:       0\n")
	if got, err := procBytes(content, "MemAvailable:"); err != nil || got != 8192000*1024 {
		t.Fatalf("got %d, %v", got, err)
	}
	for _, label := range []string{"Missing:", "HugePages_Total:"} {
		if _, err := procBytes(content, label); err == nil {
			t.Fatalf("%s was reported", label)
		}
	}
}
