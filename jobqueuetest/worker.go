package jobqueuetest

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/neyoshiiuem/go-jobqueue"
)

// RunWorkerTests runs end-to-end Worker scenarios against a backend: retries,
// backoff timing, dead-lettering, panics, crashes and shutdown.
func RunWorkerTests(t *testing.T, newBackend NewBackend) {
	tests := []struct {
		name string
		fn   func(t *testing.T, b jobqueue.Backend)
	}{
		{"ProcessesJobs", testWorkerProcesses},
		{"BackoffTiming", testWorkerBackoffTiming},
		{"DeadLettersAfterMaxAttempts", testWorkerDeadLetters},
		{"PermanentErrorSkipsRetries", testWorkerPermanent},
		{"RecoversPanics", testWorkerPanic},
		{"CrashedWorkerJobRedelivered", testWorkerCrashRedelivery},
		{"GracefulShutdownFinishesInFlight", testWorkerGracefulShutdown},
		{"ShutdownTimeoutRequeues", testWorkerShutdownTimeout},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) { tc.fn(t, newBackend(t)) })
	}
}

var quietLogger = slog.New(slog.NewTextHandler(io.Discard, nil))

func testConfig(clock jobqueue.Clock) jobqueue.Config {
	return jobqueue.Config{
		Concurrency:       2,
		LeaseDuration:     lease,
		HeartbeatInterval: 10 * time.Millisecond,
		PollInterval:      2 * time.Millisecond,
		Clock:             clock,
		Logger:            quietLogger,
		Backoff:           jobqueue.ExponentialBackoff{Base: time.Second, Max: time.Minute},
	}
}

// start runs w in the background and returns a function that stops it and
// waits for Run to return.
func start(t *testing.T, w *jobqueue.Worker) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	stopped := false
	stop = func() {
		if stopped {
			return
		}
		stopped = true
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Run: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("worker did not stop")
		}
	}
	t.Cleanup(stop)
	return stop
}

// eventually polls cond in real time; workers run asynchronously even when
// their clock is fake.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func stats(t *testing.T, b jobqueue.Backend, now time.Time) jobqueue.Stats {
	t.Helper()
	s, err := b.Stats(context.Background(), now)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func testWorkerProcesses(t *testing.T, b jobqueue.Backend) {
	clock := NewFakeClock(epoch)
	w := jobqueue.NewWorker(b, testConfig(clock))
	var got atomic.Int32
	w.Handle("count", func(ctx context.Context, j *jobqueue.Job) error {
		got.Add(1)
		return nil
	})
	for range 20 {
		enqueue(t, b, "count")
	}
	start(t, w)
	eventually(t, "20 jobs processed", func() bool { return got.Load() == 20 })
	eventually(t, "queue empty", func() bool { return stats(t, b, clock.Now()) == jobqueue.Stats{} })
}

// testWorkerBackoffTiming checks that each retry becomes due exactly
// Backoff.Delay(attempt) after the failure, using the fake clock to step
// across each boundary.
func testWorkerBackoffTiming(t *testing.T, b jobqueue.Backend) {
	clock := NewFakeClock(epoch)
	cfg := testConfig(clock)
	cfg.Concurrency = 1
	w := jobqueue.NewWorker(b, cfg)
	var attempts atomic.Int32
	w.Handle("flaky", func(ctx context.Context, j *jobqueue.Job) error {
		attempts.Add(1)
		if j.Attempts < 4 {
			return errors.New("try again")
		}
		return nil
	})
	enqueue(t, b, "flaky", jobqueue.MaxAttempts(5))
	start(t, w)

	// Jitter is off in testConfig: delays are 1s, 2s, 4s.
	for i, delay := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second} {
		n := int32(i + 1)
		eventually(t, "attempt to fail", func() bool {
			return attempts.Load() == n && stats(t, b, clock.Now()).Scheduled == 1
		})
		clock.Advance(delay - time.Microsecond)
		time.Sleep(20 * time.Millisecond) // several poll intervals
		if got := attempts.Load(); got != n {
			t.Fatalf("attempt %d ran 1µs before its backoff elapsed", got)
		}
		clock.Advance(time.Microsecond)
		eventually(t, "retry to run", func() bool { return attempts.Load() == n+1 })
	}
	eventually(t, "job acked", func() bool { return stats(t, b, clock.Now()) == jobqueue.Stats{} })
}

func testWorkerDeadLetters(t *testing.T, b jobqueue.Backend) {
	clock := NewFakeClock(epoch)
	cfg := testConfig(clock)
	cfg.Backoff = jobqueue.BackoffFunc(func(int) time.Duration { return 0 })
	w := jobqueue.NewWorker(b, cfg)
	var attempts atomic.Int32
	w.Handle("doomed", func(ctx context.Context, j *jobqueue.Job) error {
		attempts.Add(1)
		return errors.New("always fails")
	})
	id := enqueue(t, b, "doomed", jobqueue.MaxAttempts(3))
	start(t, w)
	eventually(t, "job dead", func() bool { return stats(t, b, clock.Now()).Dead == 1 })
	if n := attempts.Load(); n != 3 {
		t.Fatalf("handler ran %d times, want 3", n)
	}
	dead, err := b.ListDead(context.Background(), 0, 10)
	if err != nil || len(dead) != 1 || dead[0].ID != id || dead[0].LastError != "always fails" || dead[0].Attempts != 3 {
		t.Fatalf("ListDead = %+v, %v", dead, err)
	}
}

func testWorkerPermanent(t *testing.T, b jobqueue.Backend) {
	clock := NewFakeClock(epoch)
	w := jobqueue.NewWorker(b, testConfig(clock))
	var attempts atomic.Int32
	w.Handle("bad-input", func(ctx context.Context, j *jobqueue.Job) error {
		attempts.Add(1)
		return jobqueue.Permanent(errors.New("cannot decode payload"))
	})
	enqueue(t, b, "bad-input", jobqueue.MaxAttempts(10))
	start(t, w)
	eventually(t, "job dead", func() bool { return stats(t, b, clock.Now()).Dead == 1 })
	if n := attempts.Load(); n != 1 {
		t.Fatalf("handler ran %d times, want 1", n)
	}
}

func testWorkerPanic(t *testing.T, b jobqueue.Backend) {
	clock := NewFakeClock(epoch)
	cfg := testConfig(clock)
	cfg.Backoff = jobqueue.BackoffFunc(func(int) time.Duration { return 0 })
	w := jobqueue.NewWorker(b, cfg)
	w.Handle("panics", func(ctx context.Context, j *jobqueue.Job) error {
		if j.Attempts == 1 {
			panic("nil map write")
		}
		return nil
	})
	enqueue(t, b, "panics")
	start(t, w)
	eventually(t, "job acked on second attempt", func() bool { return stats(t, b, clock.Now()) == jobqueue.Stats{} })
	var buf bytes.Buffer
	if err := w.Metrics().WritePrometheus(&buf); err != nil {
		t.Fatal(err)
	}
	if want := `jobqueue_handler_panics_total{type="panics"} 1`; !strings.Contains(buf.String(), want) {
		t.Fatalf("metrics missing %q:\n%s", want, buf.String())
	}
}

// partitioned simulates a worker process that has died or lost its
// connection: after Claim, none of its writes reach the backend.
type partitioned struct {
	jobqueue.Backend
	cut atomic.Bool
}

var errPartitioned = errors.New("connection refused")

func (p *partitioned) Heartbeat(ctx context.Context, id, token string, until time.Time) error {
	if p.cut.Load() {
		return errPartitioned
	}
	return p.Backend.Heartbeat(ctx, id, token, until)
}

func (p *partitioned) Ack(ctx context.Context, id, token string) error {
	if p.cut.Load() {
		return errPartitioned
	}
	return p.Backend.Ack(ctx, id, token)
}

// testWorkerCrashRedelivery proves at-least-once delivery: a job whose worker
// stops heartbeating mid-handler is delivered to another worker once the
// lease expires, and the first worker cannot later complete it.
func testWorkerCrashRedelivery(t *testing.T, b jobqueue.Backend) {
	clock := NewFakeClock(epoch)

	// Worker A claims the job, then "crashes" while the handler is running.
	pa := &partitioned{Backend: b}
	cfgA := testConfig(clock)
	cfgA.Concurrency = 1
	a := jobqueue.NewWorker(pa, cfgA)
	startedA := make(chan struct{})
	releaseA := make(chan struct{})
	a.Handle("charge", func(ctx context.Context, j *jobqueue.Job) error {
		pa.cut.Store(true)
		close(startedA)
		<-releaseA
		return nil
	})
	id := enqueue(t, b, "charge")
	stopA := start(t, a)
	<-startedA

	// Worker B is healthy.
	b2 := jobqueue.NewWorker(b, testConfig(clock))
	var deliveredB atomic.Pointer[jobqueue.Job]
	b2.Handle("charge", func(ctx context.Context, j *jobqueue.Job) error {
		deliveredB.Store(j)
		return nil
	})
	start(t, b2)

	time.Sleep(30 * time.Millisecond)
	if deliveredB.Load() != nil {
		t.Fatal("job redelivered before lease expired")
	}

	clock.Advance(lease)
	eventually(t, "redelivery to worker B", func() bool { return deliveredB.Load() != nil })
	if j := deliveredB.Load(); j.ID != id || j.Attempts != 2 {
		t.Fatalf("worker B got %+v, want job %s attempt 2", j, id)
	}
	eventually(t, "job acked by B", func() bool { return stats(t, b, clock.Now()) == jobqueue.Stats{} })

	// A's handler finally returns; its stale ack must not disturb anything.
	pa.cut.Store(false)
	close(releaseA)
	stopA()
	if s := stats(t, b, clock.Now()); s != (jobqueue.Stats{}) {
		t.Fatalf("stats after A finished = %+v", s)
	}
}

func testWorkerGracefulShutdown(t *testing.T, b jobqueue.Backend) {
	clock := NewFakeClock(epoch)
	w := jobqueue.NewWorker(b, testConfig(clock))
	started := make(chan struct{})
	var finished atomic.Bool
	w.Handle("slow", func(ctx context.Context, j *jobqueue.Job) error {
		close(started)
		select {
		case <-time.After(100 * time.Millisecond):
			finished.Store(true)
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	enqueue(t, b, "slow")
	stop := start(t, w)
	<-started
	stop() // returns only after the handler is done
	if !finished.Load() {
		t.Fatal("Run returned before in-flight job finished, or the job was cancelled")
	}
	if s := stats(t, b, clock.Now()); s != (jobqueue.Stats{}) {
		t.Fatalf("stats after shutdown = %+v, want job acked", s)
	}
}

func testWorkerShutdownTimeout(t *testing.T, b jobqueue.Backend) {
	clock := NewFakeClock(epoch)
	cfg := testConfig(clock)
	cfg.ShutdownTimeout = 20 * time.Millisecond
	w := jobqueue.NewWorker(b, cfg)
	started := make(chan struct{})
	w.Handle("stuck", func(ctx context.Context, j *jobqueue.Job) error {
		close(started)
		<-ctx.Done() // only a forced shutdown gets us out
		return ctx.Err()
	})
	enqueue(t, b, "stuck", jobqueue.MaxAttempts(1))
	stop := start(t, w)
	<-started
	stop()
	// An attempt interrupted by shutdown is requeued without backoff and is
	// not dead-lettered, even though it was the job's last attempt.
	if s := stats(t, b, clock.Now()); s != (jobqueue.Stats{Ready: 1}) {
		t.Fatalf("stats after forced shutdown = %+v, want Ready: 1", s)
	}
}
