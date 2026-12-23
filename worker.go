package jobqueue

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"
)

// Handler processes one job. Returning nil acknowledges the job; returning an
// error schedules a retry (or dead-letters the job when attempts are used up
// or the error is Permanent). ctx is cancelled if the lease is lost or a
// forced shutdown begins.
type Handler func(ctx context.Context, job *Job) error

// Config configures a Worker. Zero values take the defaults noted below.
type Config struct {
	// Concurrency is the number of jobs processed at once. Default 10.
	Concurrency int
	// LeaseDuration is how long a claimed job stays invisible to other
	// workers without a heartbeat. Default 30s.
	LeaseDuration time.Duration
	// HeartbeatInterval is how often a running job's lease is extended.
	// Default LeaseDuration/3. Must be well below LeaseDuration.
	HeartbeatInterval time.Duration
	// PollInterval is how long an idle slot waits before polling again.
	// Default 1s.
	PollInterval time.Duration
	// ShutdownTimeout bounds how long Run waits for in-flight handlers after
	// its context is cancelled. When it elapses the handlers' contexts are
	// cancelled and Run keeps waiting for them to return. Zero means wait
	// indefinitely without cancelling.
	ShutdownTimeout time.Duration
	// Backoff computes retry delays. Default DefaultBackoff.
	Backoff Backoff
	// Clock supplies the time used for leases and retries. Default the
	// system clock.
	Clock Clock
	// Logger receives operational logs. Default slog.Default().
	Logger *slog.Logger
	// Metrics, if set, is updated with job outcomes. Default a new Metrics,
	// available from Worker.Metrics.
	Metrics *Metrics
}

func (c *Config) setDefaults() {
	if c.Concurrency <= 0 {
		c.Concurrency = 10
	}
	if c.LeaseDuration <= 0 {
		c.LeaseDuration = 30 * time.Second
	}
	if c.HeartbeatInterval <= 0 {
		c.HeartbeatInterval = c.LeaseDuration / 3
	}
	if c.PollInterval <= 0 {
		c.PollInterval = time.Second
	}
	if c.Backoff == nil {
		c.Backoff = DefaultBackoff
	}
	if c.Clock == nil {
		c.Clock = SystemClock
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	if c.Metrics == nil {
		c.Metrics = NewMetrics()
	}
}

// Worker claims jobs from a Backend and runs their handlers.
type Worker struct {
	backend  Backend
	cfg      Config
	mu       sync.RWMutex
	handlers map[string]Handler
}

// NewWorker returns a Worker reading from b.
func NewWorker(b Backend, cfg Config) *Worker {
	cfg.setDefaults()
	return &Worker{backend: b, cfg: cfg, handlers: make(map[string]Handler)}
}

// Handle registers h for jobType, replacing any previous handler.
func (w *Worker) Handle(jobType string, h Handler) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.handlers[jobType] = h
}

// Metrics returns the metrics this worker updates.
func (w *Worker) Metrics() *Metrics { return w.cfg.Metrics }

// Run processes jobs until ctx is cancelled, then stops claiming and waits
// for in-flight jobs to finish (see Config.ShutdownTimeout). It returns nil
// after a clean shutdown.
func (w *Worker) Run(ctx context.Context) error {
	// Handlers run under jobCtx, which outlives ctx so that cancelling Run
	// lets in-flight jobs complete. It is cancelled only by a forced
	// shutdown.
	jobCtx, forceStop := context.WithCancel(context.WithoutCancel(ctx))
	defer forceStop()

	var wg sync.WaitGroup
	for range w.cfg.Concurrency {
		wg.Go(func() { w.loop(ctx, jobCtx) })
	}

	<-ctx.Done()
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()

	if w.cfg.ShutdownTimeout > 0 {
		t := time.NewTimer(w.cfg.ShutdownTimeout)
		defer t.Stop()
		select {
		case <-done:
			return nil
		case <-t.C:
			w.cfg.Logger.Warn("jobqueue: shutdown timeout, cancelling in-flight jobs")
			forceStop()
		}
	}
	<-done
	return nil
}

// loop is one concurrency slot: claim, run, repeat.
func (w *Worker) loop(ctx, jobCtx context.Context) {
	for ctx.Err() == nil {
		now := w.cfg.Clock.Now()
		// Claim with jobCtx so a shutdown signal arriving mid-claim cannot
		// abort a claim that the backend already committed.
		job, err := w.backend.Claim(jobCtx, now, now.Add(w.cfg.LeaseDuration))
		if err != nil {
			if !errors.Is(err, ErrNoJob) {
				w.cfg.Logger.Error("jobqueue: claim failed", "err", err)
			}
			select {
			case <-ctx.Done():
			case <-time.After(w.cfg.PollInterval):
			}
			continue
		}
		w.process(jobCtx, job)
	}
}

func (w *Worker) process(parent context.Context, job *Job) {
	log := w.cfg.Logger.With("job_id", job.ID, "type", job.Type, "attempt", job.Attempts)
	ctx, cancel := context.WithCancel(parent)
	defer cancel()

	// Heartbeat until the handler returns. A lost lease cancels the handler:
	// another worker may already be running the job.
	hbDone := make(chan struct{})
	go func() {
		defer close(hbDone)
		t := time.NewTicker(w.cfg.HeartbeatInterval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				until := w.cfg.Clock.Now().Add(w.cfg.LeaseDuration)
				err := w.backend.Heartbeat(ctx, job.ID, job.LeaseToken, until)
				if errors.Is(err, ErrLeaseLost) {
					log.Warn("jobqueue: lease lost, cancelling handler")
					cancel()
					return
				}
				if err != nil && ctx.Err() == nil {
					log.Error("jobqueue: heartbeat failed", "err", err)
				}
			}
		}
	}()

	start := time.Now()
	err := w.run(ctx, job)
	elapsed := time.Since(start)
	leaseLost := ctx.Err() != nil && parent.Err() == nil
	cancel()
	<-hbDone

	var pe *PanicError
	panicked := errors.As(err, &pe)
	if panicked {
		log.Error("jobqueue: handler panicked", "panic", pe.Value, "stack", string(pe.Stack))
	}

	// Record the outcome under a context that survives a forced shutdown.
	bctx := context.WithoutCancel(parent)
	now := w.cfg.Clock.Now()
	dead := false
	var berr error
	switch {
	case leaseLost:
		// Someone else owns the job now; any write would fail anyway.
		w.cfg.Metrics.observe(job.Type, elapsed, errOr(err, ErrLeaseLost), false, panicked)
		return
	case err == nil:
		berr = w.backend.Ack(bctx, job.ID, job.LeaseToken)
	case parent.Err() != nil:
		// Forced shutdown interrupted the handler: put the job back without
		// a backoff penalty.
		berr = w.backend.Retry(bctx, job.ID, job.LeaseToken, now, "interrupted by shutdown: "+err.Error())
	case IsPermanent(err) || job.Attempts >= job.MaxAttempts:
		dead = true
		berr = w.backend.Kill(bctx, job.ID, job.LeaseToken, now, err.Error())
		log.Warn("jobqueue: job dead-lettered", "err", err)
	default:
		delay := w.cfg.Backoff.Delay(job.Attempts)
		berr = w.backend.Retry(bctx, job.ID, job.LeaseToken, now.Add(delay), err.Error())
		log.Info("jobqueue: job failed, retrying", "err", err, "delay", delay)
	}
	w.cfg.Metrics.observe(job.Type, elapsed, err, dead && berr == nil, panicked)
	if berr != nil {
		log.Error("jobqueue: recording job outcome failed", "err", berr)
	}
}

func errOr(err, fallback error) error {
	if err != nil {
		return err
	}
	return fallback
}

// run calls the handler, converting a panic into a *PanicError.
func (w *Worker) run(ctx context.Context, job *Job) (err error) {
	w.mu.RLock()
	h, ok := w.handlers[job.Type]
	w.mu.RUnlock()
	if !ok {
		return fmt.Errorf("no handler registered for job type %q", job.Type)
	}
	defer func() {
		if r := recover(); r != nil {
			err = &PanicError{Value: r, Stack: debug.Stack()}
		}
	}()
	return h(ctx, job)
}
