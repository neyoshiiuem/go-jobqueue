// Package admin serves a small HTTP API for inspecting a queue:
//
//	GET  /stats            job counts per state, as JSON
//	GET  /dlq?offset&limit dead jobs, most recent first, as JSON
//	POST /dlq/{id}/retry   move a dead job back to the queue
//	GET  /metrics          Prometheus text format
//
// It has no authentication. Bind it to localhost or put it behind something
// that does.
package admin

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"

	"github.com/neyoshiiuem/go-jobqueue"
)

const maxPageSize = 500

// Handler serves the admin API.
type Handler struct {
	backend jobqueue.Backend
	metrics *jobqueue.Metrics
	clock   jobqueue.Clock
	mux     *http.ServeMux
}

// New returns a Handler for b. metrics may be nil, in which case /metrics
// reports only queue gauges.
func New(b jobqueue.Backend, metrics *jobqueue.Metrics) *Handler {
	h := &Handler{backend: b, metrics: metrics, clock: jobqueue.SystemClock, mux: http.NewServeMux()}
	h.mux.HandleFunc("GET /stats", h.stats)
	h.mux.HandleFunc("GET /dlq", h.listDead)
	h.mux.HandleFunc("POST /dlq/{id}/retry", h.retryDead)
	h.mux.HandleFunc("GET /metrics", h.prometheus)
	return h
}

// ServeHTTP implements http.Handler.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) { h.mux.ServeHTTP(w, r) }

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func (h *Handler) stats(w http.ResponseWriter, r *http.Request) {
	s, err := h.backend.Stats(r.Context(), h.clock.Now())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, s)
}

func intParam(r *http.Request, name string, def, lo, hi int) (int, error) {
	v := r.URL.Query().Get(name)
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < lo || n > hi {
		return 0, fmt.Errorf("%s must be an integer in [%d, %d]", name, lo, hi)
	}
	return n, nil
}

// deadJob is the JSON shape of a dead job. The payload is rendered as a
// string so text payloads stay readable; invalid UTF-8 bytes are replaced.
type deadJob struct {
	ID          string `json:"id"`
	Type        string `json:"type"`
	Payload     string `json:"payload"`
	Attempts    int    `json:"attempts"`
	MaxAttempts int    `json:"max_attempts"`
	LastError   string `json:"last_error"`
	UniqueKey   string `json:"unique_key,omitempty"`
	CreatedAt   string `json:"created_at"`
}

func (h *Handler) listDead(w http.ResponseWriter, r *http.Request) {
	offset, err := intParam(r, "offset", 0, 0, 1<<31-1)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	limit, err := intParam(r, "limit", 50, 1, maxPageSize)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	jobs, err := h.backend.ListDead(r.Context(), offset, limit)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	out := make([]deadJob, len(jobs))
	for i, j := range jobs {
		out[i] = deadJob{
			ID: j.ID, Type: j.Type, Payload: string(j.Payload),
			Attempts: j.Attempts, MaxAttempts: j.MaxAttempts,
			LastError: j.LastError, UniqueKey: j.UniqueKey,
			CreatedAt: j.CreatedAt.UTC().Format("2006-01-02T15:04:05.000000Z07:00"),
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"jobs": out, "offset": offset, "limit": limit})
}

func (h *Handler) retryDead(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	err := h.backend.RetryDead(r.Context(), id, h.clock.Now())
	switch {
	case errors.Is(err, jobqueue.ErrNotFound):
		writeError(w, http.StatusNotFound, "no dead job with id "+id)
	case err != nil:
		writeError(w, http.StatusInternalServerError, err.Error())
	default:
		writeJSON(w, http.StatusOK, map[string]string{"id": id, "status": "requeued"})
	}
}

func (h *Handler) prometheus(w http.ResponseWriter, r *http.Request) {
	s, err := h.backend.Stats(r.Context(), h.clock.Now())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	fmt.Fprint(w, "# HELP jobqueue_jobs Jobs currently in each state.\n# TYPE jobqueue_jobs gauge\n")
	for _, g := range []struct {
		state string
		n     int64
	}{{"ready", s.Ready}, {"scheduled", s.Scheduled}, {"in_flight", s.InFlight}, {"dead", s.Dead}} {
		fmt.Fprintf(w, "jobqueue_jobs{state=%q} %d\n", g.state, g.n)
	}
	if h.metrics != nil {
		_ = h.metrics.WritePrometheus(w)
	}
}
