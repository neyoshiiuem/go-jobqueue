package jobqueue_test

import (
	"context"
	"testing"
	"time"

	"github.com/neyoshiiuem/go-jobqueue"
	"github.com/neyoshiiuem/go-jobqueue/jobqueuetest"
	"github.com/neyoshiiuem/go-jobqueue/memory"
)

func TestEnqueueValidation(t *testing.T) {
	c := jobqueue.NewClient(memory.New())
	ctx := context.Background()
	if _, err := c.Enqueue(ctx, "", nil); err == nil {
		t.Error("empty type accepted")
	}
	if _, err := c.Enqueue(ctx, "x", nil, jobqueue.MaxAttempts(0)); err == nil {
		t.Error("MaxAttempts(0) accepted")
	}
}

func TestEnqueueScheduling(t *testing.T) {
	now := time.Date(2026, 3, 1, 9, 0, 0, 0, time.UTC)
	b := memory.New()
	c := jobqueue.NewClient(b, jobqueue.WithClock(jobqueuetest.NewFakeClock(now)))
	ctx := context.Background()
	at := now.Add(time.Hour)
	if _, err := c.Enqueue(ctx, "delayed", nil, jobqueue.Delay(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Enqueue(ctx, "at", nil, jobqueue.Delay(time.Minute), jobqueue.RunAt(at)); err != nil {
		t.Fatal(err)
	}
	s, _ := b.Stats(ctx, now.Add(time.Minute))
	if s.Ready != 1 || s.Scheduled != 1 {
		t.Fatalf("stats at +1m = %+v, want 1 ready (Delay) and 1 scheduled (RunAt wins)", s)
	}
	j, err := b.Claim(ctx, now.Add(time.Minute), now.Add(2*time.Minute))
	if err != nil || j.Type != "delayed" || j.MaxAttempts != jobqueue.DefaultMaxAttempts {
		t.Fatalf("claim = %+v, %v", j, err)
	}
}
