package worker

import (
	"sync"

	"google.golang.org/protobuf/proto"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
)

type statusBoard struct {
	mu      sync.Mutex
	current *tesserav1.WorkerStatus
	changed chan struct{}
	paused  bool
}

func newStatusBoard(initial *tesserav1.WorkerStatus) *statusBoard {
	return &statusBoard{current: initial, changed: make(chan struct{}, 1)}
}

func (b *statusBoard) update(change func(*tesserav1.WorkerStatus)) {
	b.mu.Lock()
	defer b.mu.Unlock()
	next := proto.CloneOf(b.current)
	change(next)
	urgent := next.Health != b.current.Health
	b.current = next
	if urgent {
		b.notify()
	}
}

func (b *statusBoard) notify() {
	select {
	case b.changed <- struct{}{}:
	default:
	}
}

func (b *statusBoard) snapshot() *tesserav1.WorkerStatus {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.paused {
		return b.current
	}
	held := proto.CloneOf(b.current)
	held.Paused, held.TotalSlots, held.RestSlots, held.BusySlots = true, 0, 0, nil
	return held
}

func (b *statusBoard) pause(paused bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.paused = paused
	b.notify()
}
