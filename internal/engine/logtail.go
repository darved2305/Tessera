package engine

import (
	"bytes"
	"log/slog"
	"strings"
	"sync"
)

const (
	tailLines    = 12
	maxLineBytes = 2048
)

type logTail struct {
	logger  *slog.Logger
	mu      sync.Mutex
	partial []byte
	lines   []string
}

func (t *logTail) Write(data []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for chunk := range bytes.Lines(data) {
		text, complete := bytes.CutSuffix(chunk, []byte("\n"))
		room := maxLineBytes - len(t.partial)
		t.partial = append(t.partial, text[:min(len(text), room)]...)
		if complete {
			t.record(string(t.partial))
			t.partial = t.partial[:0]
		}
	}
	return len(data), nil
}

func (t *logTail) record(line string) {
	t.logger.Debug("engine output", "line", line)
	if len(t.lines) == tailLines {
		t.lines = t.lines[1:]
	}
	t.lines = append(t.lines, line)
}

func (t *logTail) suffix() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.lines) == 0 {
		return ""
	}
	return "\nlast engine output:\n  " + strings.Join(t.lines, "\n  ")
}
