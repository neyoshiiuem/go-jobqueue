# go-jobqueue

A small background job queue for Go: register handlers by job type, enqueue
jobs, and run them on a worker pool. Storage is pluggable; an in-memory
backend and a Redis backend are included.

The code is kept small enough to read in one sitting, and the reliability
rules are written down as a contract test suite that both backends must pass.

## Features

- Enqueue with a payload, a delay or absolute run time, a max attempt count,
  and an optional **unique key** for idempotent enqueue.
- Worker pool with configurable concurrency.
- **Leases with heartbeats**: a claimed job is invisible to other workers until
  its lease expires; running jobs extend it periodically.
- **Exponential backoff with jitter** on failure; `jobqueue.Permanent(err)`
  skips retries.
- **Dead-letter queue** after the last attempt, with list and retry.
- **Graceful shutdown**: cancelling `Run`'s context stops claiming and waits for
  in-flight handlers. An optional timeout cancels handler contexts and requeues
  what was interrupted.
- **Panic recovery**: a panicking handler counts as a failed attempt.
- Admin HTTP handler: `/stats`, `/dlq`, `/dlq/{id}/retry`, and `/metrics` in
  the Prometheus text format (written by hand, no client library).

## Guarantees and non-guarantees

**At-least-once delivery.** A job is removed only after its handler returns
`nil` and the acknowledgement reaches the backend. A job can run more than
once, for example when:

- the worker crashes or is partitioned after doing the work but before the ack;
- a handler runs longer than the lease without a successful heartbeat (the
  handler's context is cancelled when the worker notices, but the job may
  already be running elsewhere);
- a forced shutdown interrupts a handler that had side effects.

**Handlers must be idempotent.** Use the job ID or your own business key to
make repeated runs harmless.

Other things this library does **not** do:

- No exactly-once processing and no ordering guarantee. Jobs are claimed in
  `RunAt` order, but with concurrency they finish in any order.
- The unique key prevents duplicate *enqueues* while a job is pending or in
  flight. It is released when the job succeeds or dies; it is not a permanent
  deduplication record.
- Leases compare timestamps from the workers' clocks. Keep clocks reasonably
  in sync (NTP) and make the lease much longer than the expected clock skew.
- The in-memory backend loses everything on exit. The Redis backend is as
  durable as your Redis persistence settings (AOF/RDB).
- No priorities, rate limits, cron schedules or multiple named queues. Use a
  different `redisq.WithPrefix` per queue if you need isolation.
- The admin handler has no authentication.

## Usage

```go
backend := redisq.New(redis.NewClient(&redis.Options{Addr: "localhost:6379"}))
// or: backend := memory.New()

// Producer
client := jobqueue.NewClient(backend)
_, err := client.Enqueue(ctx, "send_email", payload,
	jobqueue.MaxAttempts(5),
	jobqueue.Delay(30*time.Second),
	jobqueue.UniqueKey("welcome:"+userID),
)

// Consumer
worker := jobqueue.NewWorker(backend, jobqueue.Config{
	Concurrency:     8,
	LeaseDuration:   30 * time.Second, // heartbeat every 10s by default
	ShutdownTimeout: 20 * time.Second,
})
worker.Handle("send_email", func(ctx context.Context, job *jobqueue.Job) error {
	var msg Email
	if err := json.Unmarshal(job.Payload, &msg); err != nil {
		return jobqueue.Permanent(err) // retrying will not help
	}
	return mailer.Send(ctx, msg) // an error schedules a retry
})

http.Handle("/", admin.New(backend, worker.Metrics()))

ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
defer stop()
worker.Run(ctx) // returns after in-flight jobs finish
```

A complete program is in [`examples/emailer`](examples/emailer/main.go).

## Architecture

```
jobqueue (root)   Client, Worker, Backend interface, backoff, metrics
memory/           in-process Backend (mutex + map)
redisq/           Redis Backend (sorted sets + Lua)
admin/            HTTP handler for stats, DLQ and metrics
jobqueuetest/     fake clock + contract tests run against every backend
```

The `Worker` holds no state that matters for correctness; every transition
(claim, heartbeat, ack, retry, kill) is a single atomic backend operation.
Each claim gets a fresh random **lease token**, and every later operation must
present it. That is what stops a worker whose lease expired from acking or
retrying a job that has since been handed to someone else.

Time is always passed into the backend by the worker (`Claim(ctx, now,
leaseUntil)`), never read inside it. That keeps the backends deterministic and
lets tests drive leases and backoff with a fake clock.

### Job lifecycle

```
Enqueue ─► pending ──Claim──► in flight ──Ack──► deleted
             ▲                   │
             ├──── Retry ────────┤   (failure, attempts left: run_at = now + backoff)
             ├── lease expired ──┤   (worker gone, attempts left)
             │                   └──Kill──► dead   (attempts used up or Permanent)
             └──────── RetryDead ────────── dead
```

### Redis key layout

With the default prefix `jobqueue` (the braces are a Redis Cluster hash tag, so
all keys share one slot and Lua scripts can touch them together):

| Key | Type | Contents |
| --- | --- | --- |
| `{jobqueue}:job:<id>` | hash | `type`, `payload`, `attempts`, `max_attempts`, `unique_key`, `last_error`, `created_at`, `run_at`, `token` |
| `{jobqueue}:pending` | sorted set | job IDs scored by `run_at` (Unix µs) |
| `{jobqueue}:inflight` | sorted set | job IDs scored by lease deadline |
| `{jobqueue}:dead` | sorted set | job IDs scored by time of death |
| `{jobqueue}:unique` | hash | unique key → job ID |

### The claim script

`Claim` is one Lua script ([`redisq/scripts.go`](redisq/scripts.go)), so no two
workers can claim the same job:

1. **Reap expired leases.** `ZRANGEBYSCORE inflight -inf now LIMIT 0 100`.
   Each expired job is removed from `inflight`; if it has attempts left it goes
   back to `pending` with score `now`, otherwise it moves to `dead` and its
   unique key is released.
2. **Claim.** Take the lowest-scored ID from `pending` with score `<= now`,
   `ZREM` it, `ZADD` it to `inflight` with score `leaseUntil`, `HINCRBY
   attempts 1`, store the new lease token, and return the job hash.

Heartbeat, ack, retry and kill are each a script that first checks the job is
in `inflight` and that its stored token matches the caller's.

Reaping happens inside `Claim`, so there is no separate janitor process: as
long as any worker is polling, expired jobs come back.

## Running and testing

```sh
make test          # go test -race ./...   (Redis tests use miniredis)
make all           # gofmt check + go vet + tests
make demo          # go run ./examples/emailer, admin API on localhost:8080

# Run the Redis backend tests against a real server. The selected database is
# flushed, so use a scratch DB.
REDIS_URL=redis://localhost:6379/15 make test-redis

# Demo in Docker
docker build -t go-jobqueue-emailer .
docker run --rm -p 8080:8080 go-jobqueue-emailer
```

Notable tests, all in `jobqueuetest/` and run against both backends:

- `CrashedWorkerJobRedelivered`: worker A claims a job and stops reaching the
  backend mid-handler; worker B receives the job only after the lease expires,
  and A's late ack is rejected.
- `BackoffTiming`: steps a fake clock to 1µs before and exactly at each backoff
  boundary and checks the retry runs only at the boundary.
- `ConcurrentClaimsAreExclusive`, `StaleTokenRejected`,
  `LeaseExpiryOnLastAttemptDeadLetters`, `GracefulShutdownFinishesInFlight`,
  `ShutdownTimeoutRequeues`, `RecoversPanics`, `UniqueKey`.

CI (`.github/workflows/ci.yml`) runs gofmt, vet, and the race-enabled tests
against both miniredis and a Redis service container.

## License

MIT
