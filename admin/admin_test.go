package admin_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/neyoshiiuem/go-jobqueue"
	"github.com/neyoshiiuem/go-jobqueue/admin"
	"github.com/neyoshiiuem/go-jobqueue/memory"
)

// setup returns a server with one dead job, one ready job and real metrics.
func setup(t *testing.T) (*httptest.Server, jobqueue.Backend, string) {
	t.Helper()
	b := memory.New()
	c := jobqueue.NewClient(b)
	ctx := context.Background()
	dead, err := c.Enqueue(ctx, "send_email", []byte(`{"to":"a@example.com"}`), jobqueue.MaxAttempts(1))
	if err != nil {
		t.Fatal(err)
	}

	w := jobqueue.NewWorker(b, jobqueue.Config{
		Concurrency: 1, PollInterval: time.Millisecond,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	w.Handle("send_email", func(context.Context, *jobqueue.Job) error { return errors.New("smtp down") })
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { _ = w.Run(runCtx); close(done) }()
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		if s, _ := b.Stats(ctx, time.Now()); s.Dead == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("job never died")
		}
	}
	stop()
	<-done

	if _, err := c.Enqueue(ctx, "other", nil); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(admin.New(b, w.Metrics()))
	t.Cleanup(srv.Close)
	return srv, b, dead.ID
}

func get(t *testing.T, url string) (int, string) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(body)
}

func TestStats(t *testing.T) {
	srv, _, _ := setup(t)
	code, body := get(t, srv.URL+"/stats")
	var s jobqueue.Stats
	if code != 200 || json.Unmarshal([]byte(body), &s) != nil {
		t.Fatalf("%d %s", code, body)
	}
	if s != (jobqueue.Stats{Ready: 1, Dead: 1}) {
		t.Fatalf("stats = %+v", s)
	}
}

func TestListAndRetryDead(t *testing.T) {
	srv, b, id := setup(t)
	code, body := get(t, srv.URL+"/dlq")
	var page struct {
		Jobs []struct {
			ID, Type, Payload string
			LastError         string `json:"last_error"`
		}
	}
	if code != 200 || json.Unmarshal([]byte(body), &page) != nil || len(page.Jobs) != 1 {
		t.Fatalf("%d %s", code, body)
	}
	if j := page.Jobs[0]; j.ID != id || j.LastError != "smtp down" || j.Payload != `{"to":"a@example.com"}` {
		t.Fatalf("job = %+v", j)
	}

	resp, err := http.Post(srv.URL+"/dlq/"+id+"/retry", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("retry status %d", resp.StatusCode)
	}
	if s, _ := b.Stats(context.Background(), time.Now()); s != (jobqueue.Stats{Ready: 2}) {
		t.Fatalf("stats after retry = %+v", s)
	}

	resp, err = http.Post(srv.URL+"/dlq/"+id+"/retry", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 404 {
		t.Fatalf("second retry status %d, want 404", resp.StatusCode)
	}
}

func TestListDeadValidation(t *testing.T) {
	srv, _, _ := setup(t)
	for _, q := range []string{"limit=0", "limit=501", "limit=x", "offset=-1"} {
		if code, body := get(t, srv.URL+"/dlq?"+q); code != 400 {
			t.Errorf("?%s: %d %s, want 400", q, code, body)
		}
	}
	if code, _ := get(t, srv.URL+"/dlq?offset=10"); code != 200 {
		t.Errorf("offset past end: %d", code)
	}
}

func TestMetrics(t *testing.T) {
	srv, _, _ := setup(t)
	code, body := get(t, srv.URL+"/metrics")
	if code != 200 {
		t.Fatalf("status %d", code)
	}
	for _, want := range []string{
		"# TYPE jobqueue_jobs gauge",
		`jobqueue_jobs{state="ready"} 1`,
		`jobqueue_jobs{state="dead"} 1`,
		`jobqueue_jobs_failed_total{type="send_email"} 1`,
		`jobqueue_jobs_dead_lettered_total{type="send_email"} 1`,
		`jobqueue_handler_duration_seconds_count{type="send_email"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %q in:\n%s", want, body)
		}
	}
}

func TestMethodNotAllowed(t *testing.T) {
	srv, _, _ := setup(t)
	resp, err := http.Post(srv.URL+"/stats", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("POST /stats = %d", resp.StatusCode)
	}
}
