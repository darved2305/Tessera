package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"text/tabwriter"

	"github.com/darved2305/Tessera/internal/config"
	"github.com/darved2305/Tessera/internal/engine"
	"github.com/darved2305/Tessera/internal/hardware"
)

func reportHardware(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	cfg := config.Default()
	flags := newFlags("hardware", &cfg, stderr)
	flags.StringVar(&cfg.Engine.Binary, "engine", cfg.Engine.Binary, "llama-server `executable`")
	asJSON := flags.Bool("json", false, "print JSON")
	if err := parseFlags(flags, &cfg, args); err != nil {
		return err
	}
	var report struct {
		hardware.Info
		Runtime      *engine.Runtime `json:"runtime,omitempty"`
		RuntimeError string          `json:"runtime_error,omitempty"`
	}
	var err error
	if report.Info, err = hardware.Detect(ctx); err != nil {
		return err
	}
	runtime, err := engine.Discover(ctx, cfg.Engine.Binary)
	if err != nil {
		report.RuntimeError = err.Error()
	} else {
		report.Runtime = &runtime
	}
	if *asJSON {
		encoder := json.NewEncoder(stdout)
		encoder.SetIndent("", "  ")
		return encoder.Encode(report)
	}

	table := tabwriter.NewWriter(stdout, 0, 0, 2, ' ', 0)
	printHardware(table, report.Info)
	if report.Runtime == nil {
		fmt.Fprintf(table, "Runtime\tunavailable: %s\n", report.RuntimeError)
	} else {
		printRuntime(table, *report.Runtime)
	}
	for _, missing := range report.Unavailable {
		fmt.Fprintf(table, "Unavailable\t%s\n", missing)
	}
	return table.Flush()
}

func printHardware(table io.Writer, info hardware.Info) {
	fmt.Fprintf(table, "System\t%s %s on %s\n", info.OS, info.OSVersion, info.Architecture)
	if info.Machine != "" {
		fmt.Fprintf(table, "Machine\t%s\n", info.Machine)
	}
	fmt.Fprintf(table, "CPU\t%s\n", describeCPU(info.CPU))
	shared := ""
	if info.Memory.Unified {
		shared = ", shared by CPU and GPU"
	}
	fmt.Fprintf(table, "Memory\t%s%s\n", gibibytes(info.Memory.TotalBytes), shared)
	if available := info.Memory.AvailableBytes; available != nil {
		fmt.Fprintf(table, "Available\t%s, %s\n", gibibytes(*available), info.Memory.AvailableMethod)
	}
	if info.Memory.Pressure != "" {
		fmt.Fprintf(table, "Pressure\t%s\n", info.Memory.Pressure)
	}
	for _, gpu := range info.GPUs {
		details := []string{gpu.Name}
		if gpu.Cores > 0 {
			details = append(details, fmt.Sprintf("%d cores", gpu.Cores))
		}
		if gpu.Metal != "" {
			details = append(details, gpu.Metal)
		}
		fmt.Fprintf(table, "GPU\t%s\n", strings.Join(details, ", "))
	}
}

func printRuntime(table io.Writer, runtime engine.Runtime) {
	fmt.Fprintf(table, "Runtime\tllama.cpp %s\n", runtime.Version)
	fmt.Fprintf(table, "Backend\t%s\n", runtime.Backend)
	for _, device := range runtime.Devices {
		memory := ""
		if device.MemoryBytes > 0 {
			memory = fmt.Sprintf(", %s usable by the engine", gibibytes(device.MemoryBytes))
		}
		fmt.Fprintf(table, "Device\t%s %s%s\n", device.ID, device.Name, memory)
	}
}

func describeCPU(cpu hardware.CPU) string {
	description := fmt.Sprintf("%d logical cores", cpu.LogicalCores)
	if cpu.Model != "" {
		description = cpu.Model + ", " + description
	}
	tiers := make([]string, 0, len(cpu.Tiers))
	for _, tier := range cpu.Tiers {
		tiers = append(tiers, fmt.Sprintf("%d %s", tier.Cores, tier.Name))
	}
	if len(tiers) > 0 {
		description += " (" + strings.Join(tiers, ", ") + ")"
	}
	return description
}

func gibibytes(bytes uint64) string {
	return fmt.Sprintf("%.1f GiB", float64(bytes)/(1<<30))
}
