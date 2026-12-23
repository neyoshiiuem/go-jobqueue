// Package redisq is a jobqueue.Backend on Redis.
//
// Key layout, for the default prefix "jobqueue":
//
//	{jobqueue}:job:<id>   hash   job fields (type, payload, attempts, token, ...)
//	{jobqueue}:pending    zset   job IDs scored by run_at
//	{jobqueue}:inflight   zset   job IDs scored by lease deadline
//	{jobqueue}:dead       zset   job IDs scored by the time they were killed
//	{jobqueue}:unique     hash   unique key -> job ID
//
// Every state change is a single Lua script, so it is atomic with respect to
// other workers. Scores are Unix microseconds supplied by the caller.
package redisq

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/neyoshiiuem/go-jobqueue"
)

// reapBatch bounds how many expired leases one Claim call recovers, so a
// large backlog of dead workers cannot make a single script run long.
const reapBatch = 100

// Backend implements jobqueue.Backend on Redis.
type Backend struct {
	rdb                                      redis.UniversalClient
	jobPrefix, pending, inflight, dead, uniq string
}

var _ jobqueue.Backend = (*Backend)(nil)

// Option configures a Backend.
type Option func(*Backend)

// WithPrefix namespaces all keys, so several queues can share a Redis
// database. The prefix is wrapped in a hash tag: {prefix}:pending.
func WithPrefix(p string) Option {
	return func(b *Backend) { b.setPrefix(p) }
}

// New returns a Backend using rdb.
func New(rdb redis.UniversalClient, opts ...Option) *Backend {
	b := &Backend{rdb: rdb}
	b.setPrefix("jobqueue")
	for _, o := range opts {
		o(b)
	}
	return b
}

func (b *Backend) setPrefix(p string) {
	base := "{" + p + "}:"
	b.jobPrefix = base + "job:"
	b.pending = base + "pending"
	b.inflight = base + "inflight"
	b.dead = base + "dead"
	b.uniq = base + "unique"
}

func score(t time.Time) int64 { return t.UnixMicro() }

func fromScore(s string) (time.Time, error) {
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return time.Time{}, err
	}
	return time.UnixMicro(n), nil
}

// Enqueue implements jobqueue.Backend.
func (b *Backend) Enqueue(ctx context.Context, job *jobqueue.Job) (string, bool, error) {
	args := []any{
		job.ID, b.jobPrefix, job.UniqueKey, score(job.RunAt),
		"type", job.Type,
		"payload", job.Payload,
		"attempts", job.Attempts,
		"max_attempts", job.MaxAttempts,
		"unique_key", job.UniqueKey,
		"last_error", job.LastError,
		"created_at", score(job.CreatedAt),
		"run_at", score(job.RunAt),
		"token", "",
	}
	res, err := enqueueScript.Run(ctx, b.rdb, []string{b.pending, b.uniq}, args...).Slice()
	if err != nil {
		return "", false, fmt.Errorf("redisq: enqueue: %w", err)
	}
	id, _ := res[0].(string)
	created, _ := res[1].(int64)
	return id, created == 1, nil
}

// Claim implements jobqueue.Backend.
func (b *Backend) Claim(ctx context.Context, now, leaseUntil time.Time) (*jobqueue.Job, error) {
	token := jobqueue.NewID()
	res, err := claimScript.Run(ctx, b.rdb,
		[]string{b.pending, b.inflight, b.dead, b.uniq},
		score(now), score(leaseUntil), token, b.jobPrefix, reapBatch,
	).StringSlice()
	if errors.Is(err, redis.Nil) {
		return nil, jobqueue.ErrNoJob
	}
	if err != nil {
		return nil, fmt.Errorf("redisq: claim: %w", err)
	}
	return decodeJob(res[0], res[1:])
}

// decodeJob builds a Job from HGETALL output.
func decodeJob(id string, kv []string) (*jobqueue.Job, error) {
	if len(kv)%2 != 0 {
		return nil, fmt.Errorf("redisq: malformed job %s", id)
	}
	j := &jobqueue.Job{ID: id}
	for i := 0; i < len(kv); i += 2 {
		k, v := kv[i], kv[i+1]
		var err error
		switch k {
		case "type":
			j.Type = v
		case "payload":
			j.Payload = []byte(v)
		case "attempts":
			j.Attempts, err = strconv.Atoi(v)
		case "max_attempts":
			j.MaxAttempts, err = strconv.Atoi(v)
		case "unique_key":
			j.UniqueKey = v
		case "last_error":
			j.LastError = v
		case "created_at":
			j.CreatedAt, err = fromScore(v)
		case "run_at":
			j.RunAt, err = fromScore(v)
		case "token":
			j.LeaseToken = v
		}
		if err != nil {
			return nil, fmt.Errorf("redisq: job %s field %s: %w", id, k, err)
		}
	}
	return j, nil
}

// runLeased runs a script guarded by ownsLease and maps a 0 result to
// ErrLeaseLost.
func (b *Backend) runLeased(ctx context.Context, op string, s *redis.Script, keys []string, args ...any) error {
	n, err := s.Run(ctx, b.rdb, keys, args...).Int()
	if err != nil {
		return fmt.Errorf("redisq: %s: %w", op, err)
	}
	if n == 0 {
		return jobqueue.ErrLeaseLost
	}
	return nil
}

// Heartbeat implements jobqueue.Backend.
func (b *Backend) Heartbeat(ctx context.Context, id, token string, leaseUntil time.Time) error {
	return b.runLeased(ctx, "heartbeat", heartbeatScript, []string{b.inflight},
		id, token, b.jobPrefix, score(leaseUntil))
}

// Ack implements jobqueue.Backend.
func (b *Backend) Ack(ctx context.Context, id, token string) error {
	return b.runLeased(ctx, "ack", ackScript, []string{b.inflight, b.uniq},
		id, token, b.jobPrefix)
}

// Retry implements jobqueue.Backend.
func (b *Backend) Retry(ctx context.Context, id, token string, runAt time.Time, errMsg string) error {
	return b.runLeased(ctx, "retry", retryScript, []string{b.inflight, b.pending},
		id, token, b.jobPrefix, score(runAt), errMsg)
}

// Kill implements jobqueue.Backend.
func (b *Backend) Kill(ctx context.Context, id, token string, now time.Time, errMsg string) error {
	return b.runLeased(ctx, "kill", killScript, []string{b.inflight, b.dead, b.uniq},
		id, token, b.jobPrefix, score(now), errMsg)
}

// Stats implements jobqueue.Backend.
func (b *Backend) Stats(ctx context.Context, now time.Time) (jobqueue.Stats, error) {
	nowS := strconv.FormatInt(score(now), 10)
	pipe := b.rdb.Pipeline()
	ready := pipe.ZCount(ctx, b.pending, "-inf", nowS)
	scheduled := pipe.ZCount(ctx, b.pending, "("+nowS, "+inf")
	inflight := pipe.ZCard(ctx, b.inflight)
	dead := pipe.ZCard(ctx, b.dead)
	if _, err := pipe.Exec(ctx); err != nil {
		return jobqueue.Stats{}, fmt.Errorf("redisq: stats: %w", err)
	}
	return jobqueue.Stats{
		Ready:     ready.Val(),
		Scheduled: scheduled.Val(),
		InFlight:  inflight.Val(),
		Dead:      dead.Val(),
	}, nil
}

// ListDead implements jobqueue.Backend.
func (b *Backend) ListDead(ctx context.Context, offset, limit int) ([]*jobqueue.Job, error) {
	if limit <= 0 {
		return []*jobqueue.Job{}, nil
	}
	offset = max(offset, 0)
	ids, err := b.rdb.ZRevRange(ctx, b.dead, int64(offset), int64(offset+limit-1)).Result()
	if err != nil {
		return nil, fmt.Errorf("redisq: list dead: %w", err)
	}
	pipe := b.rdb.Pipeline()
	cmds := make([]*redis.MapStringStringCmd, len(ids))
	for i, id := range ids {
		cmds[i] = pipe.HGetAll(ctx, b.jobPrefix+id)
	}
	if len(ids) > 0 {
		if _, err := pipe.Exec(ctx); err != nil {
			return nil, fmt.Errorf("redisq: list dead: %w", err)
		}
	}
	out := make([]*jobqueue.Job, 0, len(ids))
	for i, id := range ids {
		m := cmds[i].Val()
		if len(m) == 0 {
			continue // hash vanished between the two reads
		}
		kv := make([]string, 0, 2*len(m))
		for k, v := range m {
			kv = append(kv, k, v)
		}
		j, err := decodeJob(id, kv)
		if err != nil {
			return nil, err
		}
		out = append(out, j)
	}
	return out, nil
}

// RetryDead implements jobqueue.Backend.
func (b *Backend) RetryDead(ctx context.Context, id string, now time.Time) error {
	n, err := retryDeadScript.Run(ctx, b.rdb, []string{b.dead, b.pending, b.uniq},
		id, b.jobPrefix, score(now)).Int()
	if err != nil {
		return fmt.Errorf("redisq: retry dead: %w", err)
	}
	if n == 0 {
		return jobqueue.ErrNotFound
	}
	return nil
}
