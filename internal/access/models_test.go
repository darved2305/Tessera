package access

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const (
	first  = "74a4da8c9fdbcd15bd1f6d01d621410d31c6fc00986f5eb687824e7b93d7a9db"
	second = "7485fe6f11af29433bc51cab58009521f205840f5b4ae3a32fa7f92e8534fdf5"
)

func TestApprovedModels(t *testing.T) {
	directory := t.TempDir()
	if _, enforced, err := ApprovedModels(directory); err != nil || enforced {
		t.Fatalf("a new coordinator enforces approvals: %v, %v", enforced, err)
	}
	if err := ApproveModel(directory, strings.ToUpper(first), "qwen 0.5b.gguf"); err != nil {
		t.Fatal(err)
	}
	if err := ApproveModel(directory, second, "qwen3-4b.gguf"); err != nil {
		t.Fatal(err)
	}
	if err := ApproveModel(directory, second, "renamed.gguf"); err != nil {
		t.Fatal(err)
	}
	approved, enforced, err := ApprovedModels(directory)
	if err != nil || !enforced || len(approved) != 2 || approved[first] != "qwen 0.5b.gguf" || approved[second] != "renamed.gguf" {
		t.Fatalf("got %v, %v, %v", approved, enforced, err)
	}
	if err := RevokeModel(directory, first); err != nil {
		t.Fatal(err)
	}
	if err := RevokeModel(directory, first); err == nil {
		t.Fatal("revoking twice succeeded")
	}
	if err := RevokeModel(directory, second); err != nil {
		t.Fatal(err)
	}
	if approved, enforced, err := ApprovedModels(directory); err != nil || !enforced || len(approved) != 0 {
		t.Fatalf("revoking every model reopened the cluster: %v, %v, %v", approved, enforced, err)
	}
}

func TestApprovedModelsRejectBadInput(t *testing.T) {
	directory := t.TempDir()
	for _, digest := range []string{"", "abc", first[:63], first + "0", strings.Replace(first, "7", "g", 1), "../" + first[3:]} {
		if err := ApproveModel(directory, digest, "x"); err == nil {
			t.Errorf("digest %q was approved", digest)
		}
		if err := RevokeModel(directory, digest); err == nil {
			t.Errorf("digest %q was revoked", digest)
		}
	}
	for _, name := range []string{"", "line\nbreak", "bell\a", strings.Repeat("n", maxModelName+1)} {
		if err := ApproveModel(directory, first, name); err == nil {
			t.Errorf("name %q was approved", name)
		}
	}
}

func TestApprovedModelsSurviveLeftoversAndRefuseTampering(t *testing.T) {
	directory := t.TempDir()
	if err := ApproveModel(directory, first, "model.gguf"); err != nil {
		t.Fatal(err)
	}
	folder := filepath.Join(directory, modelsFolder)
	if err := os.WriteFile(filepath.Join(folder, first+"-123456"), []byte("half written"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(folder, second), 0o700); err != nil {
		t.Fatal(err)
	}
	if approved, _, err := ApprovedModels(directory); err != nil || len(approved) != 1 {
		t.Fatalf("leftovers changed the list: %v, %v", approved, err)
	}
	if err := os.Chmod(filepath.Join(folder, first), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := ApprovedModels(directory); err == nil {
		t.Fatal("a record others can read was trusted")
	}
	if err := os.Chmod(filepath.Join(folder, first), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(folder, first), []byte("bad\x00name\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := ApprovedModels(directory); err == nil {
		t.Fatal("a damaged record was trusted")
	}
}
