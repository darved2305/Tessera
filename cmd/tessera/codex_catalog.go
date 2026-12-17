package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const (
	codexProbeKey     = "TESSERA_CODEX_PROBE_KEY"
	codexProbeTimeout = time.Minute
	largestCodexBody  = 16 << 20
)

type codexProbe struct {
	listener net.Listener
	server   *http.Server
	mu       sync.Mutex
	bodies   []map[string]any
}

func startCodexProbe() (*codexProbe, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	p := &codexProbe{listener: listener}
	p.server = &http.Server{Handler: http.HandlerFunc(p.answer), ReadHeaderTimeout: 10 * time.Second}
	go p.server.Serve(listener)
	return p, nil
}

func (p *codexProbe) answer(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || !strings.HasSuffix(r.URL.Path, "/responses") {
		http.NotFound(w, r)
		return
	}
	var body map[string]any
	if err := json.NewDecoder(io.LimitReader(r.Body, largestCodexBody)).Decode(&body); err != nil {
		http.Error(w, "the request is not JSON", http.StatusBadRequest)
		return
	}
	p.mu.Lock()
	p.bodies = append(p.bodies, body)
	p.mu.Unlock()
	w.Header().Set("Content-Type", "text/event-stream")
	response := map[string]any{"id": "resp_probe", "object": "response", "status": "completed", "output": []any{},
		"usage": map[string]any{"input_tokens": 1, "output_tokens": 0, "total_tokens": 1}}
	for _, event := range []map[string]any{
		{"type": "response.created", "response": map[string]any{"id": "resp_probe", "object": "response", "status": "in_progress", "output": []any{}}},
		{"type": "response.completed", "response": response},
	} {
		data, _ := json.Marshal(event)
		fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event["type"], data)
	}
}

func (p *codexProbe) close() { p.server.Close() }

func (p *codexProbe) first() (map[string]any, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.bodies) == 0 {
		return nil, false
	}
	return p.bodies[0], true
}

func askCodex(ctx context.Context, binary, slug, catalog string) (map[string]any, error) {
	probe, err := startCodexProbe()
	if err != nil {
		return nil, err
	}
	defer probe.close()
	home, err := os.MkdirTemp("", "tessera-codex-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(home)
	settings := fmt.Sprintf("model = %q\nmodel_provider = \"probe\"\n", slug)
	if catalog != "" {
		settings += fmt.Sprintf("model_catalog_json = %q\n", catalog)
	}
	settings += fmt.Sprintf("\n[model_providers.probe]\nname = \"probe\"\nbase_url = %q\nenv_key = %q\nwire_api = \"responses\"\nrequest_max_retries = 0\nstream_max_retries = 0\n",
		"http://"+probe.listener.Addr().String()+"/v1", codexProbeKey)
	if err := os.WriteFile(filepath.Join(home, "config.toml"), []byte(settings), 0o600); err != nil {
		return nil, err
	}
	limited, cancel := context.WithTimeout(ctx, codexProbeTimeout)
	defer cancel()
	command := exec.CommandContext(limited, binary, "exec", "--skip-git-repo-check", "-s", "read-only", "-c", `approval_policy="never"`, "Reply with the word ready.")
	command.Dir = home
	command.Env = append(os.Environ(), "CODEX_HOME="+home, codexProbeKey+"=probe")
	output, runErr := command.CombinedOutput()
	if body, found := probe.first(); found {
		return body, nil
	}
	if runErr != nil {
		return nil, fmt.Errorf("%s did not send a request: %v: %s", binary, runErr, lastLines(string(output), 3))
	}
	return nil, fmt.Errorf("%s did not send a request: %s", binary, lastLines(string(output), 3))
}

func codexInstructions(body map[string]any) (string, error) {
	if text, _ := body["instructions"].(string); text != "" {
		return text, nil
	}
	input, _ := body["input"].([]any)
	if len(input) > 0 {
		first, _ := input[0].(map[string]any)
		content, _ := first["content"].([]any)
		if first["role"] == "developer" && len(content) > 0 {
			part, _ := content[0].(map[string]any)
			if text, _ := part["text"].(string); text != "" {
				return text, nil
			}
		}
	}
	return "", errors.New("Codex sent no instructions in a place Tessera knows, this Codex version may need a new Tessera")
}

func offersCustomTool(body map[string]any, name string) bool {
	tools, _ := body["tools"].([]any)
	for _, tool := range tools {
		fields, _ := tool.(map[string]any)
		if fields["type"] == "custom" && fields["name"] == name {
			return true
		}
	}
	return false
}

func codexCatalogEntry(model servedModel, instructions string) map[string]any {
	return map[string]any{
		"slug":                         model.ID,
		"display_name":                 model.ID,
		"base_instructions":            instructions,
		"apply_patch_tool_type":        "freeform",
		"context_window":               model.Context,
		"auto_compact_token_limit":     model.Context * 9 / 10,
		"supported_reasoning_levels":   []any{},
		"shell_type":                   "default",
		"visibility":                   "list",
		"supported_in_api":             true,
		"priority":                     1,
		"support_verbosity":            false,
		"truncation_policy":            map[string]any{"mode": "tokens", "limit": 10_000},
		"experimental_supported_tools": []any{},
		"input_modalities":             []any{"text"},
	}
}

func (c *checker) writeCodexCatalog(ctx context.Context, binary, path string, model servedModel) error {
	path, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	plain, err := askCodex(ctx, binary, model.ID, "")
	if err != nil {
		return err
	}
	instructions, err := codexInstructions(plain)
	if err != nil {
		return err
	}
	data, err := json.MarshalIndent(map[string]any{"models": []any{codexCatalogEntry(model, instructions)}}, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(path, append(data, '\n'), 0o644); err != nil {
		return err
	}
	cataloged, err := askCodex(ctx, binary, model.ID, path)
	if err != nil {
		return fmt.Errorf("Codex did not accept the catalog in %s: %w", path, err)
	}
	if !offersCustomTool(cataloged, "apply_patch") {
		return fmt.Errorf("Codex read the catalog in %s but still offers no apply_patch tool", path)
	}
	c.pass("Codex accepts the catalog in %s and offers its apply_patch edit tool", path)
	return nil
}

func lastLines(text string, count int) string {
	lines := strings.Split(strings.TrimSpace(text), "\n")
	return strings.Join(lines[max(len(lines)-count, 0):], " | ")
}
