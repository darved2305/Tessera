package memory

import (
	"slices"

	"github.com/darved2305/Tessera/internal/prefix"
	"github.com/darved2305/Tessera/internal/scheduler"
)

const (
	fewestWatched  = 16
	watchedPerSlot = 4
	habitWindow    = 20
)

type habits struct {
	watched []prefix.Key
	most    int
	share   scheduler.Average
}

func newHabits(slots int) habits { return habits{most: max(fewestWatched, watchedPerSlot*slots)} }

func (h *habits) ended(prompt prefix.Key) {
	h.watched = append(slices.DeleteFunc(h.watched, func(key prefix.Key) bool { return key == prompt }), prompt)
	if len(h.watched) > h.most {
		h.watched = h.watched[1:]
		h.share.Add(0, habitWindow)
	}
}

func (h *habits) asked(prompt []prefix.Boundary) {
	if len(prompt) < 2 {
		return
	}
	for _, boundary := range prompt[:len(prompt)-1] {
		if i := slices.Index(h.watched, boundary.Key); i >= 0 {
			h.watched = slices.Delete(h.watched, i, i+1)
			h.share.Add(1, habitWindow)
			return
		}
	}
}

func (h *habits) chance() float64 {
	if share, observed := h.share.Value(); observed {
		return share
	}
	return 1
}
