package hardware

import (
	"context"
	"fmt"
	"runtime"
)

type Info struct {
	OS           string   `json:"os"`
	OSVersion    string   `json:"os_version,omitempty"`
	Architecture string   `json:"architecture"`
	Machine      string   `json:"machine,omitempty"`
	CPU          CPU      `json:"cpu"`
	Memory       Memory   `json:"memory"`
	GPUs         []GPU    `json:"gpus,omitempty"`
	Unavailable  []string `json:"unavailable,omitempty"`
}

type CPU struct {
	Model         string     `json:"model,omitempty"`
	PhysicalCores int        `json:"physical_cores,omitempty"`
	LogicalCores  int        `json:"logical_cores"`
	Tiers         []CoreTier `json:"tiers,omitempty"`
}

type CoreTier struct {
	Name  string `json:"name"`
	Cores int    `json:"cores"`
}

type Memory struct {
	TotalBytes uint64 `json:"total_bytes"`
	Unified    bool   `json:"unified"`
	MemoryStatus
}

type MemoryStatus struct {
	AvailableBytes  *uint64 `json:"available_bytes,omitempty"`
	AvailableMethod string  `json:"available_method,omitempty"`
	Pressure        string  `json:"pressure,omitempty"`
}

type GPU struct {
	Name  string `json:"name"`
	Cores int    `json:"cores,omitempty"`
	Metal string `json:"metal,omitempty"`
}

type ProcessMemory struct {
	ResidentBytes      uint64  `json:"resident_bytes"`
	FootprintBytes     *uint64 `json:"footprint_bytes,omitempty"`
	PeakFootprintBytes *uint64 `json:"peak_footprint_bytes,omitempty"`
}

func Detect(ctx context.Context) (Info, error) {
	info := Info{
		OS:           runtime.GOOS,
		Architecture: runtime.GOARCH,
		CPU:          CPU{LogicalCores: runtime.NumCPU()},
	}
	if err := detectPlatform(ctx, &info); err != nil {
		return Info{}, fmt.Errorf("detect hardware: %w", err)
	}
	return info, nil
}

func (i *Info) markUnavailable(measurement string, err error) {
	i.Unavailable = append(i.Unavailable, fmt.Sprintf("%s: %v", measurement, err))
}
