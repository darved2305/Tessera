package owner

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
)

const (
	workersDirectory = "workers"
	reportFile       = "lending.json"
	lockFile         = "lending.lock"
)

type Report struct {
	Worker  string `json:"worker"`
	Pause   string `json:"pause,omitempty"`
	Reason  Reason `json:"reason,omitempty"`
	Running int    `json:"running"`
	Loaded  bool   `json:"loaded"`
}

type Reporter struct {
	worker    string
	directory string
	lock      *os.File
	last      *Report
}

func NewReporter(directory, worker string) *Reporter {
	return &Reporter{worker: worker, directory: filepath.Join(directory, workersDirectory, worker)}
}

func (r *Reporter) Write(report Report) error {
	report.Worker = r.worker
	if r.last != nil && *r.last == report {
		return nil
	}
	if r.lock == nil {
		if err := os.MkdirAll(r.directory, 0o700); err != nil {
			return fmt.Errorf("create worker state directory: %w", err)
		}
		lock, err := os.OpenFile(filepath.Join(r.directory, lockFile), os.O_CREATE|os.O_RDWR, 0o600)
		if err != nil {
			return fmt.Errorf("open worker lock: %w", err)
		}
		if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
			lock.Close()
			return fmt.Errorf("another process runs this worker: %w", err)
		}
		r.lock = lock
	}
	if err := writeJSON(filepath.Join(r.directory, reportFile), report, 0o600); err != nil {
		return fmt.Errorf("save what this worker is doing: %w", err)
	}
	r.last = &report
	return nil
}

func (r *Reporter) Close() {
	if r.lock != nil {
		os.Remove(filepath.Join(r.directory, reportFile))
		r.lock.Close()
	}
}

func RunningWorkers(directory string) ([]Report, error) {
	entries, err := os.ReadDir(filepath.Join(directory, workersDirectory))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("list the workers on this computer: %w", err)
	}
	var reports []Report
	for _, entry := range entries {
		folder := filepath.Join(directory, workersDirectory, entry.Name())
		running, err := locked(filepath.Join(folder, lockFile))
		if err != nil {
			return nil, err
		}
		if !running {
			continue
		}
		report := Report{Worker: entry.Name(), Loaded: true}
		content, err := os.ReadFile(filepath.Join(folder, reportFile))
		if err == nil {
			err = json.Unmarshal(content, &report)
		}
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("read what worker %s is doing: %w", entry.Name(), err)
		}
		reports = append(reports, report)
	}
	return reports, nil
}

func locked(path string) (bool, error) {
	file, err := os.Open(path)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read worker lock: %w", err)
	}
	defer file.Close()
	err = syscall.Flock(int(file.Fd()), syscall.LOCK_SH|syscall.LOCK_NB)
	if errors.Is(err, syscall.EWOULDBLOCK) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("test worker lock: %w", err)
	}
	return false, nil
}
