package hardware

import (
	"bytes"
	"context"
	"fmt"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"time"
)

func ReadIdleTime(ctx context.Context) (time.Duration, error) {
	output, err := exec.CommandContext(ctx, "/usr/sbin/ioreg", "-r", "-n", "IOHIDSystem", "-d", "1", "-k", "HIDIdleTime").Output()
	if err != nil {
		return 0, fmt.Errorf("read time since the last input: %w", err)
	}
	return parseIdleTime(output)
}

func parseIdleTime(output []byte) (time.Duration, error) {
	for line := range bytes.Lines(output) {
		name, value, found := strings.Cut(strings.TrimSpace(string(line)), " = ")
		if !found || name != `"HIDIdleTime"` {
			continue
		}
		nanoseconds, err := strconv.ParseInt(value, 10, 64)
		if err != nil || nanoseconds < 0 {
			return 0, fmt.Errorf("decode time since the last input %q", value)
		}
		return time.Duration(nanoseconds), nil
	}
	return 0, fmt.Errorf("time since the last input is not reported")
}

func ReadOtherCPU(ctx context.Context, window time.Duration, own []int) (float64, error) {
	seconds := max(int(window.Round(time.Second).Seconds()), 1)
	before, err := processorTime(ctx, own)
	if err != nil {
		return 0, err
	}
	output, err := exec.CommandContext(ctx, "/usr/sbin/iostat", "-n", "0", "-c", "2", "-w", strconv.Itoa(seconds)).Output()
	if err != nil {
		return 0, fmt.Errorf("read processor use: %w", err)
	}
	busy, err := parseProcessorUse(output)
	if err != nil {
		return 0, err
	}
	after, err := processorTime(ctx, own)
	if err != nil {
		return 0, err
	}
	return withoutOwn(busy, after-before, time.Duration(seconds)*time.Second, runtime.NumCPU()), nil
}

func withoutOwn(busy float64, own, window time.Duration, cores int) float64 {
	ours := max(own, 0).Seconds() / (window.Seconds() * float64(cores)) * 100
	return max(busy-ours, 0)
}

func parseProcessorUse(output []byte) (float64, error) {
	lines := strings.Split(strings.TrimSpace(string(output)), "\n")
	if len(lines) != 4 {
		return 0, fmt.Errorf("decode processor use: expected 4 lines, got %d", len(lines))
	}
	idle := -1
	for i, name := range strings.Fields(lines[1]) {
		if name == "id" {
			idle = i
		}
	}
	fields := strings.Fields(lines[3])
	if idle < 0 || idle >= len(fields) {
		return 0, fmt.Errorf("decode processor use %q", lines[3])
	}
	percent, err := strconv.ParseFloat(fields[idle], 64)
	if err != nil || percent < 0 || percent > 100 {
		return 0, fmt.Errorf("decode processor use %q", lines[3])
	}
	return 100 - percent, nil
}

func processorTime(ctx context.Context, processes []int) (time.Duration, error) {
	if len(processes) == 0 {
		return 0, nil
	}
	names := make([]string, len(processes))
	for i, process := range processes {
		names[i] = strconv.Itoa(process)
	}
	output, err := exec.CommandContext(ctx, "/bin/ps", "-o", "time=", "-p", strings.Join(names, ",")).Output()
	if err != nil && len(output) > 0 {
		return 0, fmt.Errorf("read processor time: %w", err)
	}
	total := time.Duration(0)
	for _, field := range strings.Fields(string(output)) {
		used, err := parseProcessorTime(field)
		if err != nil {
			return 0, err
		}
		total += used
	}
	return total, nil
}

func parseProcessorTime(text string) (time.Duration, error) {
	total := 0.0
	for part := range strings.SplitSeq(text, ":") {
		value, err := strconv.ParseFloat(part, 64)
		if err != nil || value < 0 {
			return 0, fmt.Errorf("decode processor time %q", text)
		}
		total = total*60 + value
	}
	return time.Duration(total * float64(time.Second)), nil
}
