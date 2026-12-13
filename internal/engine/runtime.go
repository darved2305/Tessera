package engine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/darved2305/Tessera/internal/config"
)

type Runtime struct {
	Path    string   `json:"path"`
	Version string   `json:"version"`
	Backend string   `json:"backend"`
	Devices []Device `json:"devices,omitempty"`
}

type Device struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	MemoryBytes uint64 `json:"memory_bytes,omitempty"`
}

var (
	versionPattern = regexp.MustCompile(`(?m)^version: (.+)$`)
	devicePattern  = regexp.MustCompile(`^\s+(\S+): (.+) \((\d+) MiB, \d+ MiB free\)$`)
)

func Discover(ctx context.Context, cfg config.Engine) (Runtime, error) {
	ctx, cancel := context.WithTimeout(ctx, config.Milliseconds(cfg.DiscoverTimeoutMS))
	defer cancel()
	path, err := exec.LookPath(cfg.Binary)
	if err != nil {
		return Runtime{}, fmt.Errorf("find inference engine: %w", err)
	}
	output, err := runtimeOutput(ctx, path, "--version")
	if err != nil {
		return Runtime{}, err
	}
	version := versionPattern.FindStringSubmatch(output)
	if version == nil {
		return Runtime{}, fmt.Errorf("%s did not report a llama.cpp version", path)
	}
	output, err = runtimeOutput(ctx, path, "--list-devices")
	if err != nil {
		return Runtime{}, err
	}
	devices := parseDevices(output)
	return Runtime{Path: path, Version: version[1], Backend: preferredBackend(devices), Devices: devices}, nil
}

func runtimeOutput(ctx context.Context, path, flag string) (string, error) {
	command := exec.CommandContext(ctx, path, flag)
	command.WaitDelay = time.Second
	command.Env = engineEnvironment(os.Environ(), "")
	output, err := command.CombinedOutput()
	if ctx.Err() != nil {
		return "", fmt.Errorf("run %s %s: %w", path, flag, ctx.Err())
	}
	if err != nil {
		return "", fmt.Errorf("run %s %s: %w", path, flag, err)
	}
	return string(output), nil
}

func parseDevices(output string) []Device {
	var devices []Device
	for line := range strings.Lines(output) {
		match := devicePattern.FindStringSubmatch(strings.TrimRight(line, "\r\n"))
		if match == nil {
			continue
		}
		mebibytes, err := strconv.ParseUint(match[3], 10, 32)
		if err != nil {
			continue
		}
		devices = append(devices, Device{ID: match[1], Name: match[2], MemoryBytes: mebibytes << 20})
	}
	return devices
}

func preferredBackend(devices []Device) string {
	for _, device := range devices {
		switch strings.TrimRight(device.ID, "0123456789") {
		case "MTL":
			return "metal"
		case "CUDA":
			return "cuda"
		case "ROCm":
			return "rocm"
		case "Vulkan":
			return "vulkan"
		case "SYCL":
			return "sycl"
		}
	}
	return "cpu"
}

func HashModel(ctx context.Context, path string) (string, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("open model: %w", err)
	}
	defer file.Close()
	digest := sha256.New()
	buffer := make([]byte, 1<<20)
	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		count, err := file.Read(buffer)
		digest.Write(buffer[:count])
		if err == io.EOF {
			return hex.EncodeToString(digest.Sum(nil)), nil
		}
		if err != nil {
			return "", fmt.Errorf("read model: %w", err)
		}
	}
}

func VerifyModel(ctx context.Context, path, expected string) (string, error) {
	digest, err := HashModel(ctx, path)
	if err != nil {
		return "", err
	}
	if expected != "" && digest != expected {
		return "", fmt.Errorf("model digest is %s, expected %s", digest, expected)
	}
	return digest, nil
}
