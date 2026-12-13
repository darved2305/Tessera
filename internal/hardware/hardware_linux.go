package hardware

import (
	"context"
	"fmt"
	"os"
	"strings"
)

func detectPlatform(_ context.Context, info *Info) error {
	content, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return err
	}
	total, err := procBytes(content, "MemTotal:")
	if err != nil {
		return err
	}
	info.Memory.TotalBytes = total
	if info.Memory.MemoryStatus, err = ReadMemoryStatus(); err != nil {
		info.markUnavailable("available memory", err)
	}
	release, err := os.ReadFile("/proc/sys/kernel/osrelease")
	if err != nil {
		info.markUnavailable("kernel release", err)
	}
	info.OSVersion = strings.TrimSpace(string(release))
	return nil
}

func ReadMemoryStatus() (MemoryStatus, error) {
	content, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return MemoryStatus{}, err
	}
	available, err := procBytes(content, "MemAvailable:")
	if err != nil {
		return MemoryStatus{}, err
	}
	return MemoryStatus{AvailableBytes: &available, AvailableMethod: "kernel MemAvailable estimate"}, nil
}

func ReadProcessMemory(_ context.Context, pid int) (ProcessMemory, error) {
	content, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		return ProcessMemory{}, err
	}
	resident, err := procBytes(content, "VmRSS:")
	return ProcessMemory{ResidentBytes: resident}, err
}
