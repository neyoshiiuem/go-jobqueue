package jobqueuetest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/neyoshiiuem/go-jobqueue"
)

// NewBackend returns an empty backend. It is called once per subtest.
type NewBackend func(t *testing.T) jobqueue.Backend

// epoch is the fake-clock start time used by the suite. It is truncated to
// microseconds because that is the resolution backends must preserve.
var epoch = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

const lease = 30 * time.Second

// RunBackendTests runs the backend contract: the state transitions that the
// Worker relies on, exercised directly through the Backend interface.
func RunBackendTests(t *testing.T, newBackend NewBackend) {
	tests := []struct {
		name string
		fn   func(t *testing.T, b jobqueue.Backend)
	}{
		{"EnqueueClaimAck", testEnqueueClaimAck},
		{"ClaimRespectsRunAtAndOrder", testClaimOrder},
		{"PayloadRoundTrip", testPayloadRoundTrip},
		{"UniqueKey", testUniqueKey},
		{"LeaseExpiryRedelivers", testLeaseExpiry},
		{"LeaseExpiryOnLastAttemptDeadLetters", testLeaseExpiryLastAttempt},
		{"HeartbeatExtendsLease", testHeartbeat},
		{"StaleTokenRejected", testStaleToken},
		{"Retry", testRetry},
		{"KillListAndRetryDead", testDead},
		{"Stats", testStats},
		{"ConcurrentClaimsAreExclusive", testConcurrentClaims},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) { tc.fn(t, newBackend(t)) })
	}
}

func enqueue(t *testing.T, b jobqueue.Backend, typ string, opts ...jobqueue.EnqueueOption) string {
	t.Helper()
	c := jobqueue.NewClient(b, jobqueue.WithClock(NewFakeClock(epoch)))
	res, err := c.Enqueue(context.Background(), typ, []byte(typ), opts...)
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	return res.ID
}

func claim(t *testing.T, b jobqueue.Backend, now time.Time) *jobqueue.Job {
	t.Helper()
	j, err := b.Claim(context.Background(), now, now.Add(lease))
	if err != nil {
		t.Fatalf("claim at %v: %v", now, err)
	}
	return j
}

func claimNone(t *testing.T, b jobqueue.Backend, now time.Time) {
	t.Helper()
	j, err := b.Claim(context.Background(), now, now.Add(lease))
	if !errors.Is(err, jobqueue.ErrNoJob) {
		t.Fatalf("claim at %v: got job %v err %v, want ErrNoJob", now, j, err)
	}
}

func wantStats(t *testing.T, b jobqueue.Backend, now time.Time, want jobqueue.Stats) {
	t.Helper()
	got, err := b.Stats(context.Background(), now)
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("stats = %+v, want %+v", got, want)
	}
}

func testEnqueueClaimAck(t *testing.T, b jobqueue.Backend) {
	ctx := context.Background()
	id := enqueue(t, b, "email", jobqueue.MaxAttempts(3))
	j := claim(t, b, epoch)
	if j.ID != id || j.Type != "email" || j.Attempts != 1 || j.MaxAttempts != 3 || j.LeaseToken == "" {
		t.Fatalf("claimed %+v", j)
	}
	if !j.CreatedAt.Equal(epoch) || !j.RunAt.Equal(epoch) {
		t.Fatalf("times: created %v run %v, want %v", j.CreatedAt, j.RunAt, epoch)
	}
	claimNone(t, b, epoch) // leased, not visible
	if err := b.Ack(ctx, j.ID, j.LeaseToken); err != nil {
		t.Fatal(err)
	}
	claimNone(t, b, epoch.Add(time.Hour)) // gone for good
	wantStats(t, b, epoch, jobqueue.Stats{})
}

func testClaimOrder(t *testing.T, b jobqueue.Backend) {
	// Claims are ordered by RunAt. Order among jobs with an identical RunAt
	// is not part of the contract, so the two due jobs differ by 1µs.
	late := enqueue(t, b, "late", jobqueue.Delay(10*time.Second))
	second := enqueue(t, b, "second", jobqueue.RunAt(epoch.Add(-time.Microsecond)))
	first := enqueue(t, b, "first", jobqueue.RunAt(epoch.Add(-2*time.Microsecond)))

	if j := claim(t, b, epoch); j.ID != first {
		t.Fatalf("got %s, want first", j.Type)
	}
	if j := claim(t, b, epoch); j.ID != second {
		t.Fatalf("got %s, want second", j.Type)
	}
	claimNone(t, b, epoch.Add(10*time.Second-time.Microsecond))
	if j := claim(t, b, epoch.Add(10*time.Second)); j.ID != late {
		t.Fatalf("got %s, want late", j.Type)
	}
}

func testPayloadRoundTrip(t *testing.T, b jobqueue.Backend) {
	payload := []byte{0, 1, 2, 0xff, '\n', '"', 0}
	c := jobqueue.NewClient(b, jobqueue.WithClock(NewFakeClock(epoch)))
	if _, err := c.Enqueue(context.Background(), "bin", payload); err != nil {
		t.Fatal(err)
	}
	if j := claim(t, b, epoch); !bytes.Equal(j.Payload, payload) {
		t.Fatalf("payload = %q, want %q", j.Payload, payload)
	}
}

func testUniqueKey(t *testing.T, b jobqueue.Backend) {
	ctx := context.Background()
	c := jobqueue.NewClient(b, jobqueue.WithClock(NewFakeClock(epoch)))
	r1, err := c.Enqueue(ctx, "report", nil, jobqueue.UniqueKey("report:42"))
	if err != nil || !r1.Created {
		t.Fatalf("first enqueue: %+v %v", r1, err)
	}
	r2, err := c.Enqueue(ctx, "report", nil, jobqueue.UniqueKey("report:42"))
	if err != nil || r2.Created || r2.ID != r1.ID {
		t.Fatalf("duplicate enqueue: %+v %v, want existing id %s", r2, err, r1.ID)
	}
	// Still deduplicated while in flight.
	j := claim(t, b, epoch)
	if r3, _ := c.Enqueue(ctx, "report", nil, jobqueue.UniqueKey("report:42")); r3.Created {
		t.Fatal("enqueue while in flight created a duplicate")
	}
	// Released on ack.
	if err := b.Ack(ctx, j.ID, j.LeaseToken); err != nil {
		t.Fatal(err)
	}
	r4, err := c.Enqueue(ctx, "report", nil, jobqueue.UniqueKey("report:42"))
	if err != nil || !r4.Created || r4.ID == r1.ID {
		t.Fatalf("enqueue after ack: %+v %v", r4, err)
	}
}

func testLeaseExpiry(t *testing.T, b jobqueue.Backend) {
	ctx := context.Background()
	id := enqueue(t, b, "flaky")
	first := claim(t, b, epoch)
	// The worker holding first "crashes": no heartbeat, no ack.
	claimNone(t, b, epoch.Add(lease-time.Microsecond))
	second := claim(t, b, epoch.Add(lease))
	if second.ID != id || second.Attempts != 2 || second.LeaseToken == first.LeaseToken {
		t.Fatalf("redelivered %+v", second)
	}
	if second.LastError != "lease expired" {
		t.Fatalf("LastError = %q", second.LastError)
	}
	// The original worker coming back to life must not be able to ack.
	if err := b.Ack(ctx, first.ID, first.LeaseToken); !errors.Is(err, jobqueue.ErrLeaseLost) {
		t.Fatalf("stale ack: %v, want ErrLeaseLost", err)
	}
	if err := b.Ack(ctx, second.ID, second.LeaseToken); err != nil {
		t.Fatal(err)
	}
}

func testLeaseExpiryLastAttempt(t *testing.T, b jobqueue.Backend) {
	id := enqueue(t, b, "once", jobqueue.MaxAttempts(1), jobqueue.UniqueKey("once"))
	claim(t, b, epoch)
	claimNone(t, b, epoch.Add(lease)) // reaped into the DLQ, not redelivered
	wantStats(t, b, epoch.Add(lease), jobqueue.Stats{Dead: 1})
	dead, err := b.ListDead(context.Background(), 0, 10)
	if err != nil || len(dead) != 1 || dead[0].ID != id {
		t.Fatalf("ListDead = %v, %v", dead, err)
	}
	// The unique key is released when the job dies.
	if enqueue(t, b, "once", jobqueue.UniqueKey("once")) == id {
		t.Fatal("unique key still held by dead job")
	}
}

func testHeartbeat(t *testing.T, b jobqueue.Backend) {
	ctx := context.Background()
	enqueue(t, b, "long")
	j := claim(t, b, epoch)
	if err := b.Heartbeat(ctx, j.ID, j.LeaseToken, epoch.Add(2*lease)); err != nil {
		t.Fatal(err)
	}
	claimNone(t, b, epoch.Add(lease)) // would have expired without the heartbeat
	claimNone(t, b, epoch.Add(2*lease-time.Microsecond))
	if again := claim(t, b, epoch.Add(2*lease)); again.ID != j.ID {
		t.Fatal("job not redelivered after extended lease expired")
	}
}

func testStaleToken(t *testing.T, b jobqueue.Backend) {
	ctx := context.Background()
	enqueue(t, b, "x")
	j := claim(t, b, epoch)
	now := epoch
	for name, err := range map[string]error{
		"heartbeat": b.Heartbeat(ctx, j.ID, "wrong", now.Add(lease)),
		"ack":       b.Ack(ctx, j.ID, "wrong"),
		"retry":     b.Retry(ctx, j.ID, "wrong", now, "x"),
		"kill":      b.Kill(ctx, j.ID, "wrong", now, "x"),
		"empty":     b.Ack(ctx, j.ID, ""),
		"missing":   b.Ack(ctx, "no-such-job", j.LeaseToken),
	} {
		if !errors.Is(err, jobqueue.ErrLeaseLost) {
			t.Errorf("%s: %v, want ErrLeaseLost", name, err)
		}
	}
	// The real lease is unaffected.
	if err := b.Ack(ctx, j.ID, j.LeaseToken); err != nil {
		t.Fatal(err)
	}
}

func testRetry(t *testing.T, b jobqueue.Backend) {
	ctx := context.Background()
	enqueue(t, b, "r")
	j := claim(t, b, epoch)
	if err := b.Retry(ctx, j.ID, j.LeaseToken, epoch.Add(5*time.Second), "boom"); err != nil {
		t.Fatal(err)
	}
	if err := b.Ack(ctx, j.ID, j.LeaseToken); !errors.Is(err, jobqueue.ErrLeaseLost) {
		t.Fatalf("ack after retry: %v, want ErrLeaseLost", err)
	}
	wantStats(t, b, epoch, jobqueue.Stats{Scheduled: 1})
	claimNone(t, b, epoch.Add(5*time.Second-time.Microsecond))
	again := claim(t, b, epoch.Add(5*time.Second))
	if again.Attempts != 2 || again.LastError != "boom" || !again.RunAt.Equal(epoch.Add(5*time.Second)) {
		t.Fatalf("retried job %+v", again)
	}
}

func testDead(t *testing.T, b jobqueue.Backend) {
	ctx := context.Background()
	enqueue(t, b, "a")
	enqueue(t, b, "b")
	a := claim(t, b, epoch)
	bj := claim(t, b, epoch)
	idA, idB := a.ID, bj.ID
	if err := b.Kill(ctx, a.ID, a.LeaseToken, epoch.Add(time.Second), "bad a"); err != nil {
		t.Fatal(err)
	}
	if err := b.Kill(ctx, bj.ID, bj.LeaseToken, epoch.Add(2*time.Second), "bad b"); err != nil {
		t.Fatal(err)
	}
	dead, err := b.ListDead(ctx, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(dead) != 2 || dead[0].ID != idB || dead[1].ID != idA || dead[0].LastError != "bad b" {
		t.Fatalf("ListDead = %s, want most recently killed first", describe(dead))
	}
	if page, _ := b.ListDead(ctx, 1, 10); len(page) != 1 || page[0].ID != idA {
		t.Fatalf("ListDead offset 1 = %s", describe(page))
	}
	if page, _ := b.ListDead(ctx, 5, 10); len(page) != 0 {
		t.Fatalf("ListDead past end = %s", describe(page))
	}
	claimNone(t, b, epoch.Add(time.Hour))

	if err := b.RetryDead(ctx, idA, epoch.Add(3*time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := b.RetryDead(ctx, idA, epoch); !errors.Is(err, jobqueue.ErrNotFound) {
		t.Fatalf("second RetryDead: %v, want ErrNotFound", err)
	}
	if err := b.RetryDead(ctx, "no-such-job", epoch); !errors.Is(err, jobqueue.ErrNotFound) {
		t.Fatalf("RetryDead unknown: %v, want ErrNotFound", err)
	}
	j := claim(t, b, epoch.Add(3*time.Second))
	if j.ID != idA || j.Attempts != 1 {
		t.Fatalf("revived job %+v, want a with attempts reset", j)
	}
	wantStats(t, b, epoch.Add(3*time.Second), jobqueue.Stats{InFlight: 1, Dead: 1})
}

func testStats(t *testing.T, b jobqueue.Backend) {
	enqueue(t, b, "ready1")
	enqueue(t, b, "ready2")
	enqueue(t, b, "later", jobqueue.Delay(time.Hour))
	claim(t, b, epoch)
	wantStats(t, b, epoch, jobqueue.Stats{Ready: 1, Scheduled: 1, InFlight: 1})
	wantStats(t, b, epoch.Add(time.Hour), jobqueue.Stats{Ready: 2, InFlight: 1})
}

func testConcurrentClaims(t *testing.T, b jobqueue.Backend) {
	const jobs, claimers = 50, 8
	for i := range jobs {
		enqueue(t, b, fmt.Sprintf("job-%d", i))
	}
	var (
		mu   sync.Mutex
		seen = map[string]int{}
		wg   sync.WaitGroup
	)
	for range claimers {
		wg.Go(func() {
			for {
				j, err := b.Claim(context.Background(), epoch, epoch.Add(lease))
				if errors.Is(err, jobqueue.ErrNoJob) {
					return
				}
				if err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				seen[j.ID]++
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if len(seen) != jobs {
		t.Fatalf("claimed %d distinct jobs, want %d", len(seen), jobs)
	}
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("job %s claimed %d times", id, n)
		}
	}
}

func describe(jobs []*jobqueue.Job) string {
	var buf bytes.Buffer
	for _, j := range jobs {
		fmt.Fprintf(&buf, "[%s id=%s err=%q] ", j.Type, j.ID, j.LastError)
	}
	return buf.String()
}
