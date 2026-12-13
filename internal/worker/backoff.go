package worker

import (
	"math/rand/v2"
	"time"
)

const (
	baseRetryDelay = 250 * time.Millisecond
	maxRetryDelay  = 10 * time.Second
)

func retryDelay(failures int) time.Duration {
	ceiling := maxRetryDelay
	if shift := failures - 1; shift < 6 {
		ceiling = min(baseRetryDelay<<shift, maxRetryDelay)
	}
	return ceiling/2 + rand.N(ceiling/2+1)
}
