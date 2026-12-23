// Package jobqueue is a small background job queue with pluggable storage.
//
// Producers enqueue jobs through a Client. A Worker claims due jobs from a
// Backend, runs the handler registered for the job's type and records the
// outcome: success removes the job, failure schedules a retry with
// exponential backoff, and exhausting MaxAttempts moves the job to a
// dead-letter queue.
//
// Delivery is at-least-once. A claimed job is leased to one worker for
// Config.LeaseDuration and the worker extends the lease with heartbeats while
// the handler runs. If the worker dies, the lease expires and the job is
// delivered again. Handlers must therefore be idempotent.
//
// Two backends are provided: memory (single process, for tests and
// development) and redisq (Redis sorted sets driven by Lua scripts). The
// jobqueuetest package holds the contract tests both must pass.
package jobqueue
