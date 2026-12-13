package hardware

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os/exec"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

func detectPlatform(ctx context.Context, info *Info) error {
	total, err := unix.SysctlUint64("hw.memsize")
	if err != nil {
		return fmt.Errorf("read hw.memsize: %w", err)
	}
	info.Memory.TotalBytes = total
	info.Memory.Unified = info.Architecture == "arm64"

	for name, target := range map[string]*string{
		"kern.osproductversion":    &info.OSVersion,
		"hw.model":                 &info.Machine,
		"machdep.cpu.brand_string": &info.CPU.Model,
	} {
		if *target, err = unix.Sysctl(name); err != nil {
			info.markUnavailable(name, err)
		}
	}
	if cores, err := unix.SysctlUint32("hw.physicalcpu"); err != nil {
		info.markUnavailable("physical cores", err)
	} else {
		info.CPU.PhysicalCores = int(cores)
	}
	if info.CPU.Tiers, err = coreTiers(); err != nil {
		info.markUnavailable("core tiers", err)
	}
	if info.Memory.MemoryStatus, err = ReadMemoryStatus(); err != nil {
		info.markUnavailable("available memory", err)
	}
	if info.GPUs, err = detectGPUs(ctx); err != nil {
		info.markUnavailable("gpu", err)
	}
	return nil
}

func coreTiers() ([]CoreTier, error) {
	levels, err := unix.SysctlUint32("hw.nperflevels")
	if err != nil {
		return nil, err
	}
	tiers := make([]CoreTier, 0, levels)
	for level := range levels {
		prefix := fmt.Sprintf("hw.perflevel%d.", level)
		name, err := unix.Sysctl(prefix + "name")
		if err != nil {
			return nil, err
		}
		cores, err := unix.SysctlUint32(prefix + "physicalcpu")
		if err != nil {
			return nil, err
		}
		tiers = append(tiers, CoreTier{Name: name, Cores: int(cores)})
	}
	return tiers, nil
}

func ReadMemoryStatus() (MemoryStatus, error) {
	names := []string{
		"vm.page_free_count",
		"vm.page_speculative_count",
		"vm.page_purgeable_count",
		"vm.page_pageable_external_count",
	}
	counts := make([]uint64, len(names))
	for i, name := range names {
		value, err := kernelCounter(name)
		if err != nil {
			return MemoryStatus{}, err
		}
		counts[i] = value
	}
	level, err := unix.SysctlUint32("kern.memorystatus_vm_pressure_level")
	if err != nil {
		return MemoryStatus{}, fmt.Errorf("read memory pressure: %w", err)
	}
	free, speculative, purgeable, fileBacked := counts[0], counts[1], counts[2], counts[3]
	available := (free - min(free, speculative) + purgeable + fileBacked) * uint64(unix.Getpagesize())
	return MemoryStatus{
		AvailableBytes:  &available,
		AvailableMethod: "estimate of free, purgeable and file-backed pages",
		Pressure:        pressureName(level),
	}, nil
}

func kernelCounter(name string) (uint64, error) {
	raw, err := unix.SysctlRaw(name)
	if err != nil {
		return 0, fmt.Errorf("read %s: %w", name, err)
	}
	switch len(raw) {
	case 4:
		return uint64(binary.NativeEndian.Uint32(raw)), nil
	case 8:
		return binary.NativeEndian.Uint64(raw), nil
	default:
		return 0, fmt.Errorf("read %s: unexpected size of %d bytes", name, len(raw))
	}
}

func pressureName(level uint32) string {
	switch level {
	case 1:
		return "normal"
	case 2:
		return "warning"
	case 4:
		return "critical"
	default:
		return fmt.Sprintf("unrecognized level %d", level)
	}
}

func detectGPUs(ctx context.Context) ([]GPU, error) {
	output, err := exec.CommandContext(ctx, "/usr/sbin/system_profiler", "SPDisplaysDataType", "-json").Output()
	if err != nil {
		return nil, fmt.Errorf("run system_profiler: %w", err)
	}
	return parseDisplays(output)
}

func parseDisplays(output []byte) ([]GPU, error) {
	var report struct {
		Displays []struct {
			Model string `json:"sppci_model"`
			Cores string `json:"sppci_cores"`
			Metal string `json:"spdisplays_mtlgpufamilysupport"`
		} `json:"SPDisplaysDataType"`
	}
	if err := json.Unmarshal(output, &report); err != nil {
		return nil, fmt.Errorf("decode system_profiler output: %w", err)
	}
	var gpus []GPU
	for _, display := range report.Displays {
		gpu := GPU{Name: display.Model, Metal: strings.TrimPrefix(display.Metal, "spdisplays_")}
		if display.Cores != "" {
			cores, err := strconv.Atoi(display.Cores)
			if err != nil {
				return nil, fmt.Errorf("decode gpu core count: %w", err)
			}
			gpu.Cores = cores
		}
		gpus = append(gpus, gpu)
	}
	return gpus, nil
}

func ReadProcessMemory(ctx context.Context, pid int) (ProcessMemory, error) {
	output, err := exec.CommandContext(ctx, "/bin/ps", "-o", "rss=", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		return ProcessMemory{}, fmt.Errorf("read resident memory of process %d: %w", pid, err)
	}
	kibibytes, err := strconv.ParseUint(strings.TrimSpace(string(output)), 10, 64)
	if err != nil {
		return ProcessMemory{}, fmt.Errorf("decode resident memory of process %d: %w", pid, err)
	}
	memory := ProcessMemory{ResidentBytes: kibibytes * 1024}
	output, err = exec.CommandContext(ctx, "/usr/bin/footprint", "-f", "bytes", "--noCategories", strconv.Itoa(pid)).Output()
	if err == nil {
		memory.FootprintBytes = footprintValue(output, "phys_footprint:")
		memory.PeakFootprintBytes = footprintValue(output, "phys_footprint_peak:")
	}
	return memory, nil
}

func footprintValue(output []byte, label string) *uint64 {
	for line := range bytes.Lines(output) {
		fields := strings.Fields(string(line))
		if len(fields) < 2 || fields[0] != label {
			continue
		}
		if value, err := strconv.ParseUint(fields[1], 10, 64); err == nil {
			return &value
		}
	}
	return nil
}
