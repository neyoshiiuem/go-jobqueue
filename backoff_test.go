package jobqueue_test

import (
	"testing"
	"time"

	"github.com/neyoshiiuem/go-jobqueue"
)

func TestExponentialBackoffNoJitter(t *testing.T) {
	b := jobqueue.ExponentialBackoff{Base: time.Second, Max: 10 * time.Second}
	want := []time.Duration{time.Second, time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 10 * time.Second, 10 * time.Second}
	for attempt, w := range want { // attempt 0 is treated as 1
		if got := b.Delay(attempt); got != w {
			t.Errorf("Delay(%d) = %v, want %v", attempt, got, w)
		}
	}
	if got := b.Delay(1000); got != 10*time.Second {
		t.Errorf("Delay(1000) = %v, want cap", got)
	}
}

func TestExponentialBackoffJitterBounds(t *testing.T) {
	for _, tc := range []struct {
		r    float64
		want time.Duration
	}{
		{0, 4 * time.Second},                           // no reduction
		{0.5, 3 * time.Second},                         // 4s - 4s*0.5*0.5
		{0.999999, 2*time.Second + 2*time.Microsecond}, // just above the 50% floor
	} {
		b := jobqueue.ExponentialBackoff{
			Base: time.Second, Max: time.Minute, Jitter: 0.5,
			Rand: func() float64 { return tc.r },
		}
		if got := b.Delay(3); got != tc.want {
			t.Errorf("r=%v: Delay(3) = %v, want %v", tc.r, got, tc.want)
		}
	}
}

func TestDefaultBackoffRange(t *testing.T) {
	for attempt := 1; attempt <= 30; attempt++ {
		full := min(time.Second<<(attempt-1), 10*time.Minute)
		for range 50 {
			d := jobqueue.DefaultBackoff.Delay(attempt)
			if d < full/2 || d > full {
				t.Fatalf("Delay(%d) = %v outside [%v, %v]", attempt, d, full/2, full)
			}
		}
	}
}
