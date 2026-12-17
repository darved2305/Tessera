package main

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

const fakeCodex = `#!/bin/sh
config="$CODEX_HOME/config.toml"
url=$(sed -n 's/^base_url = "\(.*\)"$/\1/p' "$config")
catalog=$(sed -n 's/^model_catalog_json = "\(.*\)"$/\1/p' "$config")
case "$FAKE_CODEX" in
silent) echo "no network"; exit 1 ;;
ignores) catalog="" ;;
esac
if [ -n "$catalog" ] && grep -q '"apply_patch_tool_type": "freeform"' "$catalog"; then
  body='{"model":"m","input":[],"tools":[{"type":"function","name":"exec_command"},{"type":"custom","name":"apply_patch"}]}'
elif [ "$FAKE_CODEX" = field ]; then
  body='{"model":"m","instructions":"You are Codex, from the field.","input":[],"tools":[]}'
else
  body='{"model":"m","input":[{"type":"message","role":"developer","content":[{"type":"input_text","text":"You are Codex, running locally."}]}],"tools":[{"type":"function","name":"exec_command"}]}'
fi
curl -s -o /dev/null -H 'Content-Type: application/json' -d "$body" "$url/responses"
[ "$FAKE_CODEX" = complains ] && { echo "stream ended early"; exit 1; }
exit 0
`

func writeFakeCodex(t *testing.T) string {
	t.Helper()
	if _, err := exec.LookPath("curl"); err != nil {
		t.Skip("the fake Codex needs curl")
	}
	path := filepath.Join(t.TempDir(), "codex")
	if err := os.WriteFile(path, []byte(fakeCodex), 0o755); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestCodexCatalogIsWrittenAndAccepted(t *testing.T) {
	binary := writeFakeCodex(t)
	model := servedModel{ID: "q3-4b.gguf", Context: 24_576}
	for behavior, want := range map[string]string{"": "You are Codex, running locally.", "field": "You are Codex, from the field.", "complains": "You are Codex, running locally."} {
		t.Setenv("FAKE_CODEX", behavior)
		var said bytes.Buffer
		c := &checker{out: &said}
		path := filepath.Join(t.TempDir(), "catalog.json")
		if err := c.writeCodexCatalog(t.Context(), binary, path, model); err != nil {
			t.Fatalf("%q: %v", behavior, err)
		}
		var written struct {
			Models []map[string]any `json:"models"`
		}
		data, err := os.ReadFile(path)
		if err != nil || json.Unmarshal(data, &written) != nil || len(written.Models) != 1 {
			t.Fatalf("%q: the catalog is %s (%v)", behavior, data, err)
		}
		entry := written.Models[0]
		if entry["slug"] != model.ID || entry["base_instructions"] != want || entry["apply_patch_tool_type"] != "freeform" ||
			entry["context_window"] != float64(24_576) || entry["auto_compact_token_limit"] != float64(22_118) {
			t.Fatalf("%q: wrong entry %v", behavior, entry)
		}
		if c.failed != 0 || !strings.Contains(said.String(), "offers its apply_patch edit tool") {
			t.Fatalf("%q: the check said %q", behavior, said.String())
		}
	}
}

func TestCodexCatalogProblemsAreReported(t *testing.T) {
	binary := writeFakeCodex(t)
	for behavior, want := range map[string]string{"silent": "did not send a request", "ignores": "still offers no apply_patch"} {
		t.Setenv("FAKE_CODEX", behavior)
		c := &checker{out: &bytes.Buffer{}}
		err := c.writeCodexCatalog(t.Context(), binary, filepath.Join(t.TempDir(), "catalog.json"), servedModel{ID: "m", Context: 8192})
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("%q: got %v, want an error containing %q", behavior, err, want)
		}
	}
}

func TestCodexInstructionsNeedAKnownPlace(t *testing.T) {
	for _, body := range []string{`{}`, `{"input":[{"role":"user","content":[{"text":"hi"}]}]}`, `{"instructions":""}`} {
		var parsed map[string]any
		json.Unmarshal([]byte(body), &parsed)
		if _, err := codexInstructions(parsed); err == nil {
			t.Fatalf("%s gave instructions", body)
		}
	}
}

func TestCodexCatalogWithInstalledCodex(t *testing.T) {
	if os.Getenv("TESSERA_TEST_CODEX") == "" {
		t.Skip("set TESSERA_TEST_CODEX to run the installed Codex against a local probe")
	}
	var said bytes.Buffer
	c := &checker{out: &said}
	path := filepath.Join(t.TempDir(), "catalog.json")
	if err := c.writeCodexCatalog(t.Context(), "codex", path, servedModel{ID: "local.gguf", Context: 24_576}); err != nil {
		t.Fatal(err)
	}
	data, _ := os.ReadFile(path)
	if !bytes.Contains(data, []byte("You are a coding agent")) {
		t.Fatalf("the catalog has no Codex instructions: %.300s", data)
	}
	t.Log(strings.TrimSpace(said.String()))
}

func TestCodexSettingsNameTheCatalog(t *testing.T) {
	var printed bytes.Buffer
	model := servedModel{ID: "m.gguf", Context: 10_000}
	if err := printCodex(&printed, "http://127.0.0.1:7421", model, "catalog.json"); err != nil {
		t.Fatal(err)
	}
	absolute, _ := filepath.Abs("catalog.json")
	if want := "model_catalog_json = \"" + absolute + "\"\n"; !strings.Contains(printed.String(), want) || !strings.Contains(printed.String(), "model_auto_compact_token_limit = 9000\n") {
		t.Fatalf("printed:\n%s", printed.String())
	}
	printed.Reset()
	printCodex(&printed, "http://127.0.0.1:7421", model, "")
	if strings.Contains(printed.String(), "model_catalog_json") || !strings.Contains(printed.String(), `base_url = "http://127.0.0.1:7421/v1"`) {
		t.Fatalf("printed without a catalog:\n%s", printed.String())
	}
}
