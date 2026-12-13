package config

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"time"
)

const DefaultAddress = "127.0.0.1:7420"

type Config struct {
	LogLevel  string `json:"log_level"`
	LogFormat string `json:"log_format"`
	Engine    Engine `json:"engine"`
	Serve     Serve  `json:"serve"`
	Join      Join   `json:"join"`
}

type Serve struct {
	Listen               string `json:"listen"`
	AllowInsecureNetwork bool   `json:"allow_insecure_network"`
	HeartbeatIntervalMS  int    `json:"heartbeat_interval_ms"`
	LeaseTimeoutMS       int    `json:"lease_timeout_ms"`
}

type Join struct {
	Coordinator string `json:"coordinator"`
	WorkerID    string `json:"worker_id"`
}

type Engine struct {
	Binary           string `json:"binary"`
	Model            string `json:"model"`
	ModelSHA256      string `json:"model_sha256"`
	ContextPerSlot   int    `json:"context_per_slot"`
	Slots            int    `json:"slots"`
	GPULayers        string `json:"gpu_layers"`
	StartupTimeoutMS int    `json:"startup_timeout_ms"`
	StopTimeoutMS    int    `json:"stop_timeout_ms"`
}

func Default() Config {
	return Config{
		LogLevel:  "info",
		LogFormat: "text",
		Engine: Engine{
			Binary:           "llama-server",
			ContextPerSlot:   4096,
			Slots:            1,
			GPULayers:        "all",
			StartupTimeoutMS: 60_000,
			StopTimeoutMS:    5_000,
		},
		Serve: Serve{
			Listen:              DefaultAddress,
			HeartbeatIntervalMS: 2_000,
			LeaseTimeoutMS:      6_000,
		},
		Join: Join{Coordinator: DefaultAddress},
	}
}

func (c *Config) LoadFile(path string) error {
	file, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open config: %w", err)
	}
	defer file.Close()
	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(c); err != nil {
		return fmt.Errorf("decode config %s: %w", path, err)
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return fmt.Errorf("decode config %s: unexpected data after the configuration object", path)
	}
	return nil
}

func (c Config) Logger(w io.Writer) (*slog.Logger, error) {
	var level slog.Level
	if err := level.UnmarshalText([]byte(c.LogLevel)); err != nil {
		return nil, fmt.Errorf("log_level: %w", err)
	}
	options := &slog.HandlerOptions{Level: level}
	switch c.LogFormat {
	case "text":
		return slog.New(slog.NewTextHandler(w, options)), nil
	case "json":
		return slog.New(slog.NewJSONHandler(w, options)), nil
	default:
		return nil, fmt.Errorf("log_format %q must be text or json", c.LogFormat)
	}
}

func (e Engine) Validate() error {
	if e.Binary == "" {
		return errors.New("engine binary is required")
	}
	if e.Model == "" {
		return errors.New("a model is required, pass --model or set engine.model")
	}
	info, err := os.Stat(e.Model)
	if err != nil {
		return fmt.Errorf("engine model: %w", err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("engine model %s is not a regular file", e.Model)
	}
	if e.ModelSHA256 != "" {
		digest, err := hex.DecodeString(e.ModelSHA256)
		if err != nil || len(digest) != 32 || strings.ToLower(e.ModelSHA256) != e.ModelSHA256 {
			return errors.New("engine model_sha256 must be 64 lowercase hexadecimal characters")
		}
	}
	if e.ContextPerSlot < 256 || e.ContextPerSlot > 1<<20 {
		return fmt.Errorf("engine context_per_slot %d is outside 256 to %d", e.ContextPerSlot, 1<<20)
	}
	if e.Slots < 1 || e.Slots > 64 {
		return fmt.Errorf("engine slots %d is outside 1 to 64", e.Slots)
	}
	if e.StartupTimeoutMS <= 0 || e.StopTimeoutMS <= 0 {
		return errors.New("engine startup_timeout_ms and stop_timeout_ms must be positive")
	}
	return nil
}

func (e Engine) StartupTimeout() time.Duration {
	return time.Duration(e.StartupTimeoutMS) * time.Millisecond
}

func (e Engine) StopTimeout() time.Duration {
	return time.Duration(e.StopTimeoutMS) * time.Millisecond
}
