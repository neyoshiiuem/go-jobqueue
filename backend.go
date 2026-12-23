package jobqueue

import (
	"context"
	"time"
)

// Backend stores jobs and implements the state transitions atomically.
//
//	Enqueue ──► pending ──Claim──► in flight ──Ack──► (deleted)
//	               ▲                  │  │
//	               └──Retry / lease ──┘  └──Kill / lease expired on last attempt──► dead
//	               ▲                                                                 │
//	               └──────────────────────────── RetryDead ──────────────────────────┘
//
// Times are passed in by the caller rather than read from the backend so that
// tests can drive them with a fake clock. All workers sharing a backend should
// therefore have reasonably synchronised clocks.
type Backend interface {
	// Enqueue stores a new pending job. If job.UniqueKey is set and a
	// pending or in-flight job already holds that key, nothing is stored and
	// the existing job's ID is returned with created == false.
	Enqueue(ctx context.Context, job *Job) (id string, created bool, err error)

	// Claim first returns jobs whose lease expired at or before now to the
	// pending set (or to the dead set if they had used their last attempt),
	// then leases the pending job with the earliest RunAt <= now until
	// leaseUntil. The order of jobs with equal RunAt is unspecified.
	// Attempts is incremented and a fresh LeaseToken is set. It returns
	// ErrNoJob if nothing is due.
	Claim(ctx context.Context, now, leaseUntil time.Time) (*Job, error)

	// Heartbeat extends a lease. It returns ErrLeaseLost if token no longer
	// owns the job.
	Heartbeat(ctx context.Context, id, token string, leaseUntil time.Time) error

	// Ack deletes a completed job and releases its unique key.
	Ack(ctx context.Context, id, token string) error

	// Retry returns an in-flight job to the pending set, due at runAt.
	Retry(ctx context.Context, id, token string, runAt time.Time, errMsg string) error

	// Kill moves an in-flight job to the dead-letter queue and releases its
	// unique key.
	Kill(ctx context.Context, id, token string, now time.Time, errMsg string) error

	// Stats counts jobs per state.
	Stats(ctx context.Context, now time.Time) (Stats, error)

	// ListDead returns dead jobs, most recently killed first.
	ListDead(ctx context.Context, offset, limit int) ([]*Job, error)

	// RetryDead moves a dead job back to pending, due at now, with its
	// attempt counter reset. It returns ErrNotFound if the job is not dead.
	RetryDead(ctx context.Context, id string, now time.Time) error
}
