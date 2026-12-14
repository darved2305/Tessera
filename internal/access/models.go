package access

import (
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"unicode"
)

// modelsFolder holds one file per approved model, named by its sha256 digest
// and holding the name it was approved under. While the folder exists only
// those files may be served. Approving the first model creates it.
const modelsFolder = "models"

const maxModelName = 256

func ApproveModel(directory, digest, name string) error {
	digest = strings.ToLower(digest)
	if !validDigest(digest) {
		return fmt.Errorf("%q is not a sha256 digest", digest)
	}
	if err := validModelName(name); err != nil {
		return err
	}
	folder := filepath.Join(directory, modelsFolder)
	if err := os.MkdirAll(folder, 0o700); err != nil {
		return fmt.Errorf("create approved models directory: %w", err)
	}
	path := filepath.Join(folder, digest)
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("replace approved model: %w", err)
	}
	return writePrivate(path, []byte(name+"\n"))
}

func RevokeModel(directory, digest string) error {
	digest = strings.ToLower(digest)
	if !validDigest(digest) {
		return fmt.Errorf("%q is not a sha256 digest", digest)
	}
	if err := os.Remove(filepath.Join(directory, modelsFolder, digest)); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("model %s is not approved", digest)
		}
		return fmt.Errorf("revoke model: %w", err)
	}
	return nil
}

// ApprovedModels returns the approved digests with their names, and whether
// approval is enforced at all.
func ApprovedModels(directory string) (map[string]string, bool, error) {
	folder := filepath.Join(directory, modelsFolder)
	entries, err := os.ReadDir(folder)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, true, fmt.Errorf("read approved models: %w", err)
	}
	approved := make(map[string]string)
	for _, entry := range entries {
		// Unfinished writes leave temporary names that are not digests.
		if !entry.Type().IsRegular() || !validDigest(entry.Name()) {
			continue
		}
		content, err := readPrivate(filepath.Join(folder, entry.Name()))
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, true, fmt.Errorf("read approved model %s: %w", entry.Name(), err)
		}
		name := strings.TrimSuffix(string(content), "\n")
		if validModelName(name) != nil {
			return nil, true, fmt.Errorf("approved model record %s is damaged", entry.Name())
		}
		approved[entry.Name()] = name
	}
	return approved, true, nil
}

func validDigest(digest string) bool {
	decoded, err := hex.DecodeString(digest)
	return err == nil && len(decoded) == 32 && digest == strings.ToLower(digest)
}

func validModelName(name string) error {
	if name == "" || len(name) > maxModelName || strings.ContainsFunc(name, func(r rune) bool { return !unicode.IsPrint(r) }) {
		return fmt.Errorf("model name must be 1 to %d printable characters", maxModelName)
	}
	return nil
}
