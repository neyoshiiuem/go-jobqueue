package jobqueue

import (
	"context"
	"errors"
	"time"
)

// DefaultMaxAttempts is used when MaxAttempts is not given to Enqueue.
const DefaultMaxAttempts = 10

// Client enqueues jobs.
type Client struct {
	backend Backend
	clock   Clock
}

// ClientOption configures a Client.
type ClientOption func(*Client)

// WithClock sets the clock used to compute RunAt and CreatedAt.
func WithClock(c Clock) ClientOption { return func(cl *Client) { cl.clock = c } }

// NewClient returns a Client that writes to b.
func NewClient(b Backend, opts ...ClientOption) *Client {
	c := &Client{backend: b, clock: SystemClock}
	for _, o := range opts {
		o(c)
	}
	return c
}

// EnqueueOption configures a single job.
type EnqueueOption func(*enqueueOptions)

type enqueueOptions struct {
	delay       time.Duration
	runAt       time.Time
	maxAttempts int
	uniqueKey   string
}

// Delay makes the job due d from now.
func Delay(d time.Duration) EnqueueOption { return func(o *enqueueOptions) { o.delay = d } }

// RunAt makes the job due at t. It takes precedence over Delay.
func RunAt(t time.Time) EnqueueOption { return func(o *enqueueOptions) { o.runAt = t } }

// MaxAttempts sets how many times the job may be claimed before it is
// dead-lettered. n must be at least 1.
func MaxAttempts(n int) EnqueueOption { return func(o *enqueueOptions) { o.maxAttempts = n } }

// UniqueKey makes Enqueue idempotent: while a pending or in-flight job holds
// key, enqueueing another job with the same key returns the existing job's
// ID instead of creating a new one. The key is released when the job is
// acknowledged or dead-lettered.
func UniqueKey(key string) EnqueueOption { return func(o *enqueueOptions) { o.uniqueKey = key } }

// EnqueueResult describes the outcome of Enqueue.
type EnqueueResult struct {
	ID string
	// Created is false when a job with the same unique key already existed.
	Created bool
}

// Enqueue stores a job of the given type. payload is passed to the handler
// unchanged; encoding is up to the caller.
func (c *Client) Enqueue(ctx context.Context, jobType string, payload []byte, opts ...EnqueueOption) (EnqueueResult, error) {
	if jobType == "" {
		return EnqueueResult{}, errors.New("jobqueue: job type is required")
	}
	o := enqueueOptions{maxAttempts: DefaultMaxAttempts}
	for _, fn := range opts {
		fn(&o)
	}
	if o.maxAttempts < 1 {
		return EnqueueResult{}, errors.New("jobqueue: MaxAttempts must be at least 1")
	}
	now := c.clock.Now()
	runAt := o.runAt
	if runAt.IsZero() {
		runAt = now.Add(o.delay)
	}
	job := &Job{
		ID:          NewID(),
		Type:        jobType,
		Payload:     payload,
		MaxAttempts: o.maxAttempts,
		UniqueKey:   o.uniqueKey,
		CreatedAt:   now,
		RunAt:       runAt,
	}
	id, created, err := c.backend.Enqueue(ctx, job)
	if err != nil {
		return EnqueueResult{}, err
	}
	return EnqueueResult{ID: id, Created: created}, nil
}
