package jobqueue

import (
	"fmt"
	"io"
	"slices"
	"sync"
	"time"
)

// Metrics counts job outcomes per job type. A Worker updates it; the admin
// package renders it in the Prometheus text exposition format.
type Metrics struct {
	mu      sync.Mutex
	perType map[string]*typeMetrics
}

type typeMetrics struct {
	succeeded, failed, deadLettered, panics uint64
	durationSum                             float64 // seconds
	durationCount                           uint64
}

// NewMetrics returns an empty Metrics.
func NewMetrics() *Metrics { return &Metrics{perType: make(map[string]*typeMetrics)} }

func (m *Metrics) get(jobType string) *typeMetrics {
	t, ok := m.perType[jobType]
	if !ok {
		t = &typeMetrics{}
		m.perType[jobType] = t
	}
	return t
}

func (m *Metrics) observe(jobType string, d time.Duration, err error, dead, panicked bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	t := m.get(jobType)
	t.durationSum += d.Seconds()
	t.durationCount++
	if err == nil {
		t.succeeded++
	} else {
		t.failed++
	}
	if dead {
		t.deadLettered++
	}
	if panicked {
		t.panics++
	}
}

// WritePrometheus writes the counters in the Prometheus text format.
func (m *Metrics) WritePrometheus(w io.Writer) error {
	m.mu.Lock()
	types := make([]string, 0, len(m.perType))
	snap := make(map[string]typeMetrics, len(m.perType))
	for k, v := range m.perType {
		types = append(types, k)
		snap[k] = *v
	}
	m.mu.Unlock()
	slices.Sort(types)

	series := []struct {
		name, help, kind string
		value            func(typeMetrics) string
	}{
		{"jobqueue_jobs_succeeded_total", "Handler runs that returned nil.", "counter",
			func(t typeMetrics) string { return fmt.Sprint(t.succeeded) }},
		{"jobqueue_jobs_failed_total", "Handler runs that returned an error or panicked.", "counter",
			func(t typeMetrics) string { return fmt.Sprint(t.failed) }},
		{"jobqueue_jobs_dead_lettered_total", "Jobs moved to the dead-letter queue by this worker.", "counter",
			func(t typeMetrics) string { return fmt.Sprint(t.deadLettered) }},
		{"jobqueue_handler_panics_total", "Handler panics recovered by the worker.", "counter",
			func(t typeMetrics) string { return fmt.Sprint(t.panics) }},
	}
	for _, s := range series {
		if _, err := fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n", s.name, s.help, s.name, s.kind); err != nil {
			return err
		}
		for _, typ := range types {
			if _, err := fmt.Fprintf(w, "%s{type=%q} %s\n", s.name, typ, s.value(snap[typ])); err != nil {
				return err
			}
		}
	}
	// Handler duration as a summary without quantiles: _sum and _count are
	// enough for rate(sum)/rate(count) average latency.
	const d = "jobqueue_handler_duration_seconds"
	if _, err := fmt.Fprintf(w, "# HELP %s Handler run time.\n# TYPE %s summary\n", d, d); err != nil {
		return err
	}
	for _, typ := range types {
		t := snap[typ]
		if _, err := fmt.Fprintf(w, "%s_sum{type=%q} %g\n%s_count{type=%q} %d\n", d, typ, t.durationSum, d, typ, t.durationCount); err != nil {
			return err
		}
	}
	return nil
}
