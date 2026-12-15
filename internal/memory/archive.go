package memory

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"golang.org/x/sys/unix"

	"github.com/darved2305/Tessera/internal/prefix"
)

const (
	indexFile = "index.json"
	extension = ".kv"
)

var (
	errWriteBudget = errors.New("the hourly write limit was reached")
	errDiskSpace   = errors.New("free disk space is below the configured minimum")
	errTooLarge    = errors.New("the conversation is larger than the storage limit")
)

type entry struct {
	File       string            `json:"file"`
	Boundaries []prefix.Boundary `json:"boundaries"`
	Tokens     int               `json:"tokens"`
	Bytes      int64             `json:"bytes"`
	UsedAt     time.Time         `json:"used_at"`

	users int
}

type index struct {
	Identity string   `json:"identity"`
	Entries  []*entry `json:"entries"`
}

type write struct {
	at    time.Time
	bytes int64
}

type archive struct {
	config        Config
	entries       []*entry
	writes        []write
	bytesPerToken float64
}

func openArchive(config Config) (*archive, error) {
	if err := Prepare(config.Directory); err != nil {
		return nil, err
	}
	a := &archive{config: config}
	var stored index
	content, err := os.ReadFile(filepath.Join(config.Directory, indexFile))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("read conversation index: %w", err)
	}
	if err == nil && json.Unmarshal(content, &stored) == nil && stored.Identity == config.Identity {
		for _, candidate := range stored.Entries {
			if a.valid(candidate) {
				a.entries = append(a.entries, candidate)
				a.bytesPerToken = float64(candidate.Bytes) / float64(candidate.Tokens)
			}
		}
	}
	if err := a.removeUnknownFiles(); err != nil {
		return nil, err
	}
	a.shrink(0)
	return a, a.expire(time.Now())
}

func Prepare(directory string) error {
	if directory == "" {
		return nil
	}
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return fmt.Errorf("create conversation storage: %w", err)
	}
	if err := os.Chmod(directory, 0o700); err != nil {
		return fmt.Errorf("protect conversation storage: %w", err)
	}
	return nil
}

func (a *archive) valid(candidate *entry) bool {
	if candidate == nil || filepath.Base(candidate.File) != candidate.File || !strings.HasSuffix(candidate.File, extension) ||
		candidate.Tokens < 1 || len(candidate.Boundaries) == 0 {
		return false
	}
	info, err := os.Lstat(a.path(candidate))
	return err == nil && info.Mode().IsRegular() && info.Size() == candidate.Bytes && candidate.Bytes > 0
}

func (a *archive) removeUnknownFiles() error {
	files, err := os.ReadDir(a.config.Directory)
	if err != nil {
		return fmt.Errorf("list conversation storage: %w", err)
	}
	for _, file := range files {
		known := slices.ContainsFunc(a.entries, func(e *entry) bool { return e.File == file.Name() })
		if !known && strings.HasSuffix(file.Name(), extension) {
			if err := os.Remove(filepath.Join(a.config.Directory, file.Name())); err != nil {
				return fmt.Errorf("remove stale conversation: %w", err)
			}
		}
	}
	return nil
}

func (a *archive) path(e *entry) string { return filepath.Join(a.config.Directory, e.File) }

func (a *archive) keys() []prefix.Key {
	var keys []prefix.Key
	for _, saved := range a.entries {
		for _, boundary := range saved.Boundaries {
			keys = append(keys, boundary.Key)
		}
	}
	return keys
}

func (a *archive) find(wanted []prefix.Boundary, betterThan int) *entry {
	var best *entry
	for _, saved := range a.entries {
		if bytes, _ := prefix.Shared(saved.Boundaries, wanted); bytes > betterThan {
			best, betterThan = saved, bytes
		}
	}
	return best
}

func (a *archive) holds(boundaries []prefix.Boundary) bool {
	last := boundaries[len(boundaries)-1].Key
	return slices.ContainsFunc(a.entries, func(saved *entry) bool {
		return len(saved.Boundaries) >= len(boundaries) && saved.Boundaries[len(boundaries)-1].Key == last
	})
}

func (a *archive) reserve(now time.Time, boundaries []prefix.Boundary, tokens int) (*entry, error) {
	expected := int64(a.bytesPerToken * float64(tokens))
	if expected > a.config.LimitBytes {
		return nil, errTooLarge
	}
	a.writes = slices.DeleteFunc(a.writes, func(w write) bool { return now.Sub(w.at) >= time.Hour })
	written := expected
	for _, w := range a.writes {
		written += w.bytes
	}
	if written > a.config.HourlyBytes {
		return nil, errWriteBudget
	}
	var volume unix.Statfs_t
	if err := unix.Statfs(a.config.Directory, &volume); err != nil {
		return nil, fmt.Errorf("read free disk space: %w", err)
	}
	if int64(volume.Bavail)*int64(volume.Bsize)-expected < a.config.MinFreeBytes {
		return nil, errDiskSpace
	}
	a.shrink(expected)
	return &entry{File: rand.Text() + extension, Boundaries: boundaries, Tokens: tokens, UsedAt: now}, nil
}

func (a *archive) commit(now time.Time, saved *entry) error {
	info, err := os.Stat(a.path(saved))
	if err != nil {
		return fmt.Errorf("read saved conversation: %w", err)
	}
	saved.Bytes = info.Size()
	a.writes = append(a.writes, write{at: now, bytes: saved.Bytes})
	a.bytesPerToken = float64(saved.Bytes) / float64(saved.Tokens)
	a.removeWhere(func(old *entry) bool {
		return len(old.Boundaries) <= len(saved.Boundaries) && old.Boundaries[len(old.Boundaries)-1].Key == saved.Boundaries[len(old.Boundaries)-1].Key
	})
	a.entries = append(a.entries, saved)
	a.shrink(0)
	return a.write()
}

func (a *archive) abandon(pending *entry) { os.Remove(a.path(pending)) }

func (a *archive) remove(saved *entry) {
	a.removeWhere(func(candidate *entry) bool { return candidate == saved })
}

func (a *archive) removeWhere(unwanted func(*entry) bool) {
	a.entries = slices.DeleteFunc(a.entries, func(candidate *entry) bool {
		if candidate.users > 0 || !unwanted(candidate) {
			return false
		}
		os.Remove(a.path(candidate))
		return true
	})
}

func (a *archive) shrink(incoming int64) {
	total := incoming
	for _, saved := range a.entries {
		total += saved.Bytes
	}
	slices.SortFunc(a.entries, func(x, y *entry) int { return x.UsedAt.Compare(y.UsedAt) })
	a.removeWhere(func(oldest *entry) bool {
		if total <= a.config.LimitBytes {
			return false
		}
		total -= oldest.Bytes
		return true
	})
}

func (a *archive) expire(now time.Time) error {
	before := len(a.entries)
	a.removeWhere(func(saved *entry) bool { return now.Sub(saved.UsedAt) > a.config.MaxAge })
	if len(a.entries) == before {
		return nil
	}
	return a.write()
}

func (a *archive) write() error {
	content, err := json.Marshal(index{Identity: a.config.Identity, Entries: a.entries})
	if err != nil {
		return fmt.Errorf("encode conversation index: %w", err)
	}
	temporary := filepath.Join(a.config.Directory, indexFile+".new")
	if err := os.WriteFile(temporary, content, 0o600); err != nil {
		return fmt.Errorf("write conversation index: %w", err)
	}
	if err := os.Rename(temporary, filepath.Join(a.config.Directory, indexFile)); err != nil {
		return fmt.Errorf("replace conversation index: %w", err)
	}
	return nil
}
