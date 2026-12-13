package worker

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

func LoadOrCreateID(directory string) (string, error) {
	path := filepath.Join(directory, "worker-id")
	content, err := os.ReadFile(path)
	if err == nil {
		id := strings.TrimSpace(string(content))
		if id == "" {
			return "", fmt.Errorf("worker identity file %s is empty", path)
		}
		return id, nil
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return "", fmt.Errorf("read worker identity: %w", err)
	}
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return "", fmt.Errorf("create worker state directory: %w", err)
	}
	id := "worker-" + strings.ToLower(rand.Text()[:10])
	temporary, err := os.CreateTemp(directory, "worker-id-*")
	if err != nil {
		return "", fmt.Errorf("create worker identity: %w", err)
	}
	defer os.Remove(temporary.Name())
	_, writeErr := temporary.WriteString(id + "\n")
	if err := errors.Join(writeErr, temporary.Close()); err != nil {
		return "", fmt.Errorf("write worker identity: %w", err)
	}
	if err := os.Link(temporary.Name(), path); errors.Is(err, fs.ErrExist) {
		return LoadOrCreateID(directory)
	} else if err != nil {
		return "", fmt.Errorf("save worker identity: %w", err)
	}
	return id, nil
}
