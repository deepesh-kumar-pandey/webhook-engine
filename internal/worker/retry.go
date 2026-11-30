package worker

import (
	"math/rand"
	"time"
)

const (
	baseRetryDelay = 2 * time.Second
	maxRetryDelay  = 5 * time.Minute
)

func calculateRetryDelay(attempt int) time.Duration {
	if attempt <= 0 {
		return 0
	}

	delay := baseRetryDelay

	for i := 1; i < attempt; i++ {
		if delay >= maxRetryDelay/2 {
			delay = maxRetryDelay
			break
		}

		delay *= 2
	}

	// #nosec G404 -- Retry jitter does not require cryptographically secure randomness.
	return time.Duration(rand.Int63n(int64(delay) + 1))
}
