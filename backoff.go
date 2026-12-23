package jobqueue

import (
	"math/rand/v2"
	"time"
)

// Backoff decides how long to wait before retrying a failed job.
// attempt is the number of attempts made so far (1 after the first failure).
type Backoff interface {
	Delay(attempt int) time.Duration
}

// BackoffFunc adapts a function to the Backoff interface.
type BackoffFunc func(attempt int) time.Duration

// Delay implements Backoff.
func (f BackoffFunc) Delay(attempt int) time.Duration { return f(attempt) }

// ExponentialBackoff doubles the delay on every attempt, starting at Base and
// capped at Max, then subtracts a random fraction of up to Jitter.
//
// With Jitter = 0.5 the delay for attempt n lies in
// [d/2, d] where d = min(Max, Base*2^(n-1)), which spreads retries of jobs
// that failed together while keeping a lower bound on the wait.
type ExponentialBackoff struct {
	Base   time.Duration
	Max    time.Duration
	Jitter float64        // 0 disables jitter, 1 allows the delay to reach zero
	Rand   func() float64 // returns [0,1); defaults to math/rand/v2.Float64
}

// DefaultBackoff is used when Config.Backoff is nil: 1s, 2s, 4s, ... capped at
// 10 minutes, with up to 50% jitter.
var DefaultBackoff Backoff = ExponentialBackoff{Base: time.Second, Max: 10 * time.Minute, Jitter: 0.5}

// Delay implements Backoff.
func (b ExponentialBackoff) Delay(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	d := b.Base
	for i := 1; i < attempt && d < b.Max; i++ {
		d *= 2 // stops once d >= Max, so it cannot overflow for sane Max
	}
	if d > b.Max {
		d = b.Max
	}
	if b.Jitter > 0 {
		r := b.Rand
		if r == nil {
			r = rand.Float64
		}
		j := min(b.Jitter, 1)
		d -= time.Duration(float64(d) * j * r())
	}
	return d
}
