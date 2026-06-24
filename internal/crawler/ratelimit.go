package crawler

import (
	"context"
	"time"
)

// rateLimiter is a simple global token-bucket: a ticker emits one token every
// 1/RPS seconds, and wait blocks until a token is available. A nil ticker
// channel means "unlimited" and never blocks.
type rateLimiter struct {
	ticker *time.Ticker
	ch     <-chan time.Time
}

func newRateLimiter(rps float64) *rateLimiter {
	if rps <= 0 {
		return &rateLimiter{}
	}
	interval := time.Duration(float64(time.Second) / rps)
	if interval <= 0 {
		interval = time.Nanosecond
	}
	t := time.NewTicker(interval)
	return &rateLimiter{ticker: t, ch: t.C}
}

// wait blocks for the next token, or returns ctx.Err() if cancelled first.
func (r *rateLimiter) wait(ctx context.Context) error {
	if r.ch == nil {
		return nil
	}
	select {
	case <-r.ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
