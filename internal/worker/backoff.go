package worker

import (
	"math/rand/v2"
	"time"
)

type Backoff struct {
	Base time.Duration
	Max  time.Duration
}

func (b Backoff) delay(failures int) time.Duration {
	ceiling := b.Base
	for range failures - 1 {
		if ceiling >= b.Max/2 {
			ceiling = b.Max
			break
		}
		ceiling *= 2
	}
	return ceiling/2 + rand.N(ceiling/2+1)
}
