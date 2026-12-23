package redisq_test

import (
	"context"
	"os"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/neyoshiiuem/go-jobqueue"
	"github.com/neyoshiiuem/go-jobqueue/jobqueuetest"
	"github.com/neyoshiiuem/go-jobqueue/redisq"
)

// newBackend returns a backend on a fresh keyspace. With REDIS_URL set it
// uses that server (and flushes the selected database, so point it at a
// scratch DB); otherwise it starts an in-process miniredis.
func newBackend(t *testing.T) jobqueue.Backend {
	t.Helper()
	var rdb *redis.Client
	if url := os.Getenv("REDIS_URL"); url != "" {
		opt, err := redis.ParseURL(url)
		if err != nil {
			t.Fatalf("REDIS_URL: %v", err)
		}
		rdb = redis.NewClient(opt)
		if err := rdb.FlushDB(context.Background()).Err(); err != nil {
			t.Fatalf("flush: %v", err)
		}
	} else {
		rdb = redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
	}
	t.Cleanup(func() { rdb.Close() })
	return redisq.New(rdb, redisq.WithPrefix("test"))
}

func TestBackendContract(t *testing.T) { jobqueuetest.RunBackendTests(t, newBackend) }

func TestWorker(t *testing.T) { jobqueuetest.RunWorkerTests(t, newBackend) }

func TestKeyLayout(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()
	c := jobqueue.NewClient(redisq.New(rdb, redisq.WithPrefix("app")))
	res, err := c.Enqueue(context.Background(), "email", []byte("hi"), jobqueue.UniqueKey("k"))
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"{app}:pending", "{app}:unique", "{app}:job:" + res.ID} {
		if !mr.Exists(key) {
			t.Errorf("key %q missing; keys: %v", key, mr.Keys())
		}
	}
	if got := mr.HGet("{app}:job:"+res.ID, "payload"); got != "hi" {
		t.Errorf("payload = %q", got)
	}
}
