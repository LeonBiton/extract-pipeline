package backoff

import (
	"context"
	"math/rand/v2"
	"time"
)

// Backoff produces exponential delays with full jitter. Not thread-safe.
type Backoff struct {
	Initial time.Duration
	Max     time.Duration
	ceiling time.Duration
}

// Next returns a random delay in [0, ceiling], then doubles the ceiling.
func (b *Backoff) Next() time.Duration {
	if b.ceiling == 0 {
		b.ceiling = b.Initial
	}
	delay := rand.N(b.ceiling + 1)
	b.ceiling = min(b.ceiling*2, b.Max)
	return delay
}

func (b *Backoff) Reset() {
	b.ceiling = 0
}

// Sleep reports false if ctx ended first.
func Sleep(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}
