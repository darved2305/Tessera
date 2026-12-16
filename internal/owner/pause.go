package owner

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"time"
)

const (
	pauseFile     = "pause.json"
	maxPauseBytes = 4096
)

type Pause struct {
	ID    string    `json:"id"`
	Until time.Time `json:"until,omitzero"`
}

func WritePause(directory string, until time.Time) (Pause, error) {
	pause := Pause{ID: rand.Text(), Until: until}
	if err := writeJSON(filepath.Join(directory, pauseFile), pause, 0o644); err != nil {
		return Pause{}, fmt.Errorf("save the pause: %w", err)
	}
	return pause, nil
}

func RemovePause(directory string) (bool, error) {
	err := os.Remove(filepath.Join(directory, pauseFile))
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("remove the pause: %w", err)
	}
	return true, nil
}

func ReadPause(directory string, now time.Time) (*Pause, error) {
	path := filepath.Join(directory, pauseFile)
	info, err := os.Stat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return &Pause{}, fmt.Errorf("read the pause: %w", err)
	}
	if info.Size() > maxPauseBytes {
		return &Pause{}, fmt.Errorf("read the pause: %s is too large", path)
	}
	content, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return &Pause{}, fmt.Errorf("read the pause: %w", err)
	}
	var pause Pause
	if err := json.Unmarshal(content, &pause); err != nil {
		return &Pause{}, fmt.Errorf("decode %s: %w", path, err)
	}
	if !pause.Until.IsZero() && !now.Before(pause.Until) {
		return nil, nil
	}
	return &pause, nil
}

func writeJSON(path string, value any, mode os.FileMode) error {
	content, err := json.Marshal(value)
	if err != nil {
		return err
	}
	file, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	_, err = file.Write(content)
	if err := errors.Join(err, file.Chmod(mode), file.Close()); err != nil {
		return err
	}
	return os.Rename(file.Name(), path)
}
