// Command emailer is a runnable demo: it enqueues fake "send email" jobs,
// processes them with a worker pool, and serves the admin API.
//
//	go run ./examples/emailer                 # in-memory backend
//	REDIS_URL=redis://localhost:6379/0 go run ./examples/emailer
//
// About one send in four fails and is retried with backoff; addresses at
// bounce.example are rejected permanently and land in the dead-letter queue.
// While it runs, try:
//
//	curl localhost:8080/stats
//	curl localhost:8080/dlq
//	curl -X POST localhost:8080/dlq/<id>/retry
//	curl localhost:8080/metrics
//
// Press Ctrl-C to stop; in-flight sends finish before the process exits.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/neyoshiiuem/go-jobqueue"
	"github.com/neyoshiiuem/go-jobqueue/admin"
	"github.com/neyoshiiuem/go-jobqueue/memory"
	"github.com/neyoshiiuem/go-jobqueue/redisq"
)

type email struct {
	To      string `json:"to"`
	Subject string `json:"subject"`
}

func main() {
	addr := flag.String("addr", "localhost:8080", "admin HTTP listen address")
	count := flag.Int("n", 20, "number of emails to enqueue")
	runFor := flag.Duration("for", 0, "stop after this long (0 = until Ctrl-C)")
	flag.Parse()

	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if err := run(log, *addr, *count, *runFor); err != nil {
		log.Error("exiting", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger, addr string, count int, runFor time.Duration) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if runFor > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, runFor)
		defer cancel()
	}

	backend, closeBackend, err := openBackend(ctx, log)
	if err != nil {
		return err
	}
	defer closeBackend()

	worker := jobqueue.NewWorker(backend, jobqueue.Config{
		Concurrency:     4,
		LeaseDuration:   10 * time.Second,
		PollInterval:    200 * time.Millisecond,
		ShutdownTimeout: 15 * time.Second,
		Backoff:         jobqueue.ExponentialBackoff{Base: 500 * time.Millisecond, Max: 5 * time.Second, Jitter: 0.5},
		Logger:          log,
	})
	worker.Handle("send_email", sendEmail(log))

	// Enqueue the demo batch. The unique key makes re-running the demo
	// against the same Redis idempotent while earlier jobs are still queued.
	client := jobqueue.NewClient(backend)
	for i := range count {
		to := fmt.Sprintf("user%d@example.com", i)
		if i%7 == 6 {
			to = fmt.Sprintf("user%d@bounce.example", i)
		}
		payload, _ := json.Marshal(email{To: to, Subject: "Welcome!"})
		res, err := client.Enqueue(ctx, "send_email", payload,
			jobqueue.MaxAttempts(4),
			jobqueue.UniqueKey("welcome:"+to),
			jobqueue.Delay(time.Duration(i)*100*time.Millisecond),
		)
		if err != nil {
			return fmt.Errorf("enqueue: %w", err)
		}
		if !res.Created {
			log.Info("already queued", "to", to, "job_id", res.ID)
		}
	}

	srv := &http.Server{Addr: addr, Handler: admin.New(backend, worker.Metrics()), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		log.Info("admin API listening", "addr", "http://"+addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("admin server", "err", err)
			stop()
		}
	}()

	err = worker.Run(ctx) // blocks until ctx is done and in-flight jobs finish
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)

	if s, serr := backend.Stats(shutdownCtx, time.Now()); serr == nil {
		log.Info("stopped", "ready", s.Ready, "scheduled", s.Scheduled, "in_flight", s.InFlight, "dead", s.Dead)
	}
	return err
}

func sendEmail(log *slog.Logger) jobqueue.Handler {
	return func(ctx context.Context, job *jobqueue.Job) error {
		var e email
		if err := json.Unmarshal(job.Payload, &e); err != nil {
			return jobqueue.Permanent(fmt.Errorf("decode payload: %w", err))
		}
		if strings.HasSuffix(e.To, "@bounce.example") {
			return jobqueue.Permanent(fmt.Errorf("mailbox %s does not exist", e.To))
		}
		// Pretend to talk to an SMTP server.
		select {
		case <-time.After(time.Duration(100+rand.IntN(400)) * time.Millisecond):
		case <-ctx.Done():
			return ctx.Err()
		}
		if rand.IntN(4) == 0 {
			return errors.New("smtp: 421 service not available, try again later")
		}
		log.Info("sent", "to", e.To, "attempt", job.Attempts)
		return nil
	}
}

func openBackend(ctx context.Context, log *slog.Logger) (jobqueue.Backend, func(), error) {
	url := os.Getenv("REDIS_URL")
	if url == "" {
		log.Info("using in-memory backend (set REDIS_URL to use Redis)")
		return memory.New(), func() {}, nil
	}
	opt, err := redis.ParseURL(url)
	if err != nil {
		return nil, nil, fmt.Errorf("REDIS_URL: %w", err)
	}
	rdb := redis.NewClient(opt)
	if err := rdb.Ping(ctx).Err(); err != nil {
		rdb.Close()
		return nil, nil, fmt.Errorf("redis: %w", err)
	}
	log.Info("using Redis backend", "addr", opt.Addr)
	return redisq.New(rdb), func() { rdb.Close() }, nil
}
