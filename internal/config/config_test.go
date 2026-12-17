package config

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeFile(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoadFileKeepsDefaultsForOmittedFields(t *testing.T) {
	cfg := Default()
	if err := cfg.LoadFile(writeFile(t, `{"engine":{"slots":3}}`)); err != nil {
		t.Fatal(err)
	}
	if cfg.Engine.Slots != 3 || cfg.Engine.ContextPerSlot != 4096 || cfg.LogLevel != "info" {
		t.Fatalf("unexpected configuration: %+v", cfg)
	}
}

func TestLoadFileRejectsMistakes(t *testing.T) {
	for name, content := range map[string]string{
		"unknown field": `{"engine":{"slot":3}}`,
		"wrong type":    `{"engine":{"slots":"3"}}`,
		"trailing data": `{} {}`,
		"empty":         ``,
	} {
		t.Run(name, func(t *testing.T) {
			cfg := Default()
			if err := cfg.LoadFile(writeFile(t, content)); err == nil {
				t.Fatal("configuration was accepted")
			}
		})
	}
}

func TestEngineValidate(t *testing.T) {
	model := writeFile(t, "weights")
	for name, test := range map[string]struct {
		change func(*Engine)
		want   string
	}{
		"valid":           {func(*Engine) {}, ""},
		"missing model":   {func(e *Engine) { e.Model = "" }, "model is required"},
		"absent model":    {func(e *Engine) { e.Model += ".absent" }, "no such file"},
		"directory":       {func(e *Engine) { e.Model = filepath.Dir(e.Model) }, "not a regular file"},
		"short digest":    {func(e *Engine) { e.ModelSHA256 = "abcd" }, "model_sha256"},
		"no slots":        {func(e *Engine) { e.Slots = 0 }, "slots"},
		"rest slots":      {func(e *Engine) { e.Slots, e.RestSlots = 4, 2 }, ""},
		"negative rest":   {func(e *Engine) { e.RestSlots = -1 }, "rest_slots"},
		"no prompt cache": {func(e *Engine) { e.CacheRAMMB = 0 }, ""},
		"negative cache":  {func(e *Engine) { e.CacheRAMMB = -1 }, "cache_ram_mb"},
		"too many slots":  {func(e *Engine) { e.Slots, e.RestSlots = 60, 5 }, "rest_slots"},
		"small context":   {func(e *Engine) { e.ContextPerSlot = 1 }, "context_per_slot"},
		"no stop timeout": {func(e *Engine) { e.StopTimeoutMS = 0 }, "stop_timeout_ms"},
	} {
		t.Run(name, func(t *testing.T) {
			engine := Default().Engine
			engine.Model = model
			test.change(&engine)
			err := engine.Validate()
			if test.want == "" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("got %v, want an error containing %q", err, test.want)
			}
		})
	}
}

func TestLoggerRejectsUnknownSettings(t *testing.T) {
	for _, cfg := range []Config{{LogLevel: "loud", LogFormat: "text"}, {LogLevel: "info", LogFormat: "xml"}} {
		if _, err := cfg.Logger(io.Discard); err == nil {
			t.Fatalf("accepted %+v", cfg)
		}
	}
}
