// Package memory is an in-process jobqueue.Backend for tests and local
// development. Jobs are lost when the process exits.
package memory

import (
	"cmp"
	"context"
	"slices"
	"sync"
	"time"

	"github.com/neyoshiiuem/go-jobqueue"
)

type state int

const (
	pending state = iota
	inFlight
	dead
)

type entry struct {
	job        jobqueue.Job
	state      state
	leaseUntil time.Time // inFlight only
	deadAt     time.Time // dead only
	seq        uint64    // enqueue order, breaks RunAt ties
}

// Backend is a mutex-protected map of jobs. Claim scans all jobs, which is
// fine for the volumes a test or dev setup sees.
type Backend struct {
	mu     sync.Mutex
	jobs   map[string]*entry
	unique map[string]string // unique key -> job ID
	seq    uint64
}

var _ jobqueue.Backend = (*Backend)(nil)

// New returns an empty Backend.
func New() *Backend {
	return &Backend{jobs: make(map[string]*entry), unique: make(map[string]string)}
}

func clone(j *jobqueue.Job) *jobqueue.Job {
	c := *j
	c.Payload = slices.Clone(j.Payload)
	return &c
}

// Enqueue implements jobqueue.Backend.
func (b *Backend) Enqueue(_ context.Context, job *jobqueue.Job) (string, bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if job.UniqueKey != "" {
		if id, ok := b.unique[job.UniqueKey]; ok {
			return id, false, nil
		}
		b.unique[job.UniqueKey] = job.ID
	}
	b.seq++
	b.jobs[job.ID] = &entry{job: *clone(job), state: pending, seq: b.seq}
	return job.ID, true, nil
}

// Claim implements jobqueue.Backend.
func (b *Backend) Claim(_ context.Context, now, leaseUntil time.Time) (*jobqueue.Job, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	var best *entry
	for _, e := range b.jobs {
		if e.state == inFlight && !e.leaseUntil.After(now) {
			b.expireLease(e, now)
		}
		if e.state != pending || e.job.RunAt.After(now) {
			continue
		}
		if best == nil || e.job.RunAt.Before(best.job.RunAt) ||
			(e.job.RunAt.Equal(best.job.RunAt) && e.seq < best.seq) {
			best = e
		}
	}
	if best == nil {
		return nil, jobqueue.ErrNoJob
	}
	best.state = inFlight
	best.leaseUntil = leaseUntil
	best.job.Attempts++
	best.job.LeaseToken = jobqueue.NewID()
	return clone(&best.job), nil
}

// expireLease handles a job whose worker stopped heartbeating.
func (b *Backend) expireLease(e *entry, now time.Time) {
	e.job.LeaseToken = ""
	e.job.LastError = "lease expired"
	if e.job.Attempts >= e.job.MaxAttempts {
		b.kill(e, now)
		return
	}
	e.state = pending
	e.job.RunAt = now
}

func (b *Backend) kill(e *entry, now time.Time) {
	e.state = dead
	e.deadAt = now
	b.releaseUnique(e)
}

func (b *Backend) releaseUnique(e *entry) {
	if k := e.job.UniqueKey; k != "" && b.unique[k] == e.job.ID {
		delete(b.unique, k)
	}
}

// leased returns the in-flight entry owned by token, or ErrLeaseLost.
func (b *Backend) leased(id, token string) (*entry, error) {
	e, ok := b.jobs[id]
	if !ok || e.state != inFlight || token == "" || e.job.LeaseToken != token {
		return nil, jobqueue.ErrLeaseLost
	}
	return e, nil
}

// Heartbeat implements jobqueue.Backend.
func (b *Backend) Heartbeat(_ context.Context, id, token string, leaseUntil time.Time) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	e, err := b.leased(id, token)
	if err != nil {
		return err
	}
	e.leaseUntil = leaseUntil
	return nil
}

// Ack implements jobqueue.Backend.
func (b *Backend) Ack(_ context.Context, id, token string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	e, err := b.leased(id, token)
	if err != nil {
		return err
	}
	b.releaseUnique(e)
	delete(b.jobs, id)
	return nil
}

// Retry implements jobqueue.Backend.
func (b *Backend) Retry(_ context.Context, id, token string, runAt time.Time, errMsg string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	e, err := b.leased(id, token)
	if err != nil {
		return err
	}
	e.state = pending
	e.job.RunAt = runAt
	e.job.LastError = errMsg
	e.job.LeaseToken = ""
	return nil
}

// Kill implements jobqueue.Backend.
func (b *Backend) Kill(_ context.Context, id, token string, now time.Time, errMsg string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	e, err := b.leased(id, token)
	if err != nil {
		return err
	}
	e.job.LastError = errMsg
	e.job.LeaseToken = ""
	b.kill(e, now)
	return nil
}

// Stats implements jobqueue.Backend.
func (b *Backend) Stats(_ context.Context, now time.Time) (jobqueue.Stats, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	var s jobqueue.Stats
	for _, e := range b.jobs {
		switch {
		case e.state == inFlight:
			s.InFlight++
		case e.state == dead:
			s.Dead++
		case e.job.RunAt.After(now):
			s.Scheduled++
		default:
			s.Ready++
		}
	}
	return s, nil
}

// ListDead implements jobqueue.Backend.
func (b *Backend) ListDead(_ context.Context, offset, limit int) ([]*jobqueue.Job, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	var deadEntries []*entry
	for _, e := range b.jobs {
		if e.state == dead {
			deadEntries = append(deadEntries, e)
		}
	}
	slices.SortFunc(deadEntries, func(x, y *entry) int {
		if c := y.deadAt.Compare(x.deadAt); c != 0 {
			return c
		}
		return cmp.Compare(y.seq, x.seq)
	})
	if offset < 0 {
		offset = 0
	}
	if offset >= len(deadEntries) || limit <= 0 {
		return []*jobqueue.Job{}, nil
	}
	deadEntries = deadEntries[offset:min(len(deadEntries), offset+limit)]
	out := make([]*jobqueue.Job, len(deadEntries))
	for i, e := range deadEntries {
		out[i] = clone(&e.job)
	}
	return out, nil
}

// RetryDead implements jobqueue.Backend.
func (b *Backend) RetryDead(_ context.Context, id string, now time.Time) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	e, ok := b.jobs[id]
	if !ok || e.state != dead {
		return jobqueue.ErrNotFound
	}
	if k := e.job.UniqueKey; k != "" {
		if _, taken := b.unique[k]; taken {
			// Another job claimed the key while this one was dead; keep
			// that one as the holder and drop the key from this job.
			e.job.UniqueKey = ""
		} else {
			b.unique[k] = e.job.ID
		}
	}
	e.state = pending
	e.job.Attempts = 0
	e.job.RunAt = now
	return nil
}
