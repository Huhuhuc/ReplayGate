package metrics

import (
	"fmt"
	"io"
	"sort"
	"strconv"
	"sync"
	"time"
)

type histogram struct {
	bounds []float64
	counts []uint64
	sum    float64
	count  uint64
}

func (h *histogram) observe(v float64) {
	if v < 0 {
		v = 0
	}
	h.count++
	h.sum += v
	for i, b := range h.bounds {
		if v <= b {
			h.counts[i]++
		}
	}
}

type Metrics struct {
	mu                sync.Mutex
	created           uint64
	succeeded         uint64
	failed            uint64
	retries           uint64
	leaseReclaims     uint64
	rateLimited       uint64
	rateLimitFallback uint64
	httpByStatus      map[int]uint64
	queueWait         histogram
	runSeconds        histogram
	e2eSeconds        histogram
}

func New() *Metrics {
	bounds := []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60}
	return &Metrics{
		httpByStatus: map[int]uint64{},
		queueWait:    histogram{bounds: bounds, counts: make([]uint64, len(bounds))},
		runSeconds:   histogram{bounds: bounds, counts: make([]uint64, len(bounds))},
		e2eSeconds:   histogram{bounds: bounds, counts: make([]uint64, len(bounds))},
	}
}

func (m *Metrics) IncCreated() { m.mu.Lock(); m.created++; m.mu.Unlock() }

func (m *Metrics) IncFinished(state string) {
	m.mu.Lock()
	if state == "succeeded" {
		m.succeeded++
	} else {
		m.failed++
	}
	m.mu.Unlock()
}

func (m *Metrics) IncRetry()        { m.mu.Lock(); m.retries++; m.mu.Unlock() }
func (m *Metrics) IncLeaseReclaim() { m.mu.Lock(); m.leaseReclaims++; m.mu.Unlock() }

func (m *Metrics) IncRateLimited(fallback bool) {
	m.mu.Lock()
	m.rateLimited++
	if fallback {
		m.rateLimitFallback++
	}
	m.mu.Unlock()
}

func (m *Metrics) ObserveQueueWait(d time.Duration) { m.observeHist(&m.queueWait, d) }
func (m *Metrics) ObserveRun(d time.Duration)       { m.observeHist(&m.runSeconds, d) }
func (m *Metrics) ObserveE2E(d time.Duration)       { m.observeHist(&m.e2eSeconds, d) }

func (m *Metrics) observeHist(h *histogram, d time.Duration) {
	m.mu.Lock()
	h.observe(d.Seconds())
	m.mu.Unlock()
}

func (m *Metrics) ObserveHTTP(status int) {
	m.mu.Lock()
	m.httpByStatus[status]++
	m.mu.Unlock()
}

func writeHistogram(w io.Writer, name string, h histogram) {
	fmt.Fprintf(w, "# HELP replaygate_%s_seconds elapsed seconds for the task lifecycle\n", name)
	fmt.Fprintf(w, "# TYPE replaygate_%s_seconds histogram\n", name)
	for i, b := range h.bounds {
		le := strconv.FormatFloat(b, 'g', -1, 64)
		fmt.Fprintf(w, "replaygate_%s_seconds_bucket{le=%q} %d\n", name, le, h.counts[i])
	}
	fmt.Fprintf(w, "replaygate_%s_seconds_bucket{le=\"+Inf\"} %d\n", name, h.count)
	fmt.Fprintf(w, "replaygate_%s_seconds_sum %s\n", name, strconv.FormatFloat(h.sum, 'g', -1, 64))
	fmt.Fprintf(w, "replaygate_%s_seconds_count %d\n", name, h.count)
}

func (m *Metrics) WritePrometheus(w io.Writer, stateCounts map[string]int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	fmt.Fprintln(w, "# HELP replaygate_tasks_created_total tasks accepted by the API")
	fmt.Fprintln(w, "# TYPE replaygate_tasks_created_total counter")
	fmt.Fprintf(w, "replaygate_tasks_created_total %d\n", m.created)
	fmt.Fprintln(w, "# TYPE replaygate_tasks_succeeded_total counter")
	fmt.Fprintf(w, "replaygate_tasks_succeeded_total %d\n", m.succeeded)
	fmt.Fprintln(w, "# TYPE replaygate_tasks_failed_total counter")
	fmt.Fprintf(w, "replaygate_tasks_failed_total %d\n", m.failed)
	fmt.Fprintln(w, "# TYPE replaygate_task_retries_total counter")
	fmt.Fprintf(w, "replaygate_task_retries_total %d\n", m.retries)
	fmt.Fprintln(w, "# TYPE replaygate_lease_reclaims_total counter")
	fmt.Fprintf(w, "replaygate_lease_reclaims_total %d\n", m.leaseReclaims)
	fmt.Fprintln(w, "# TYPE replaygate_rate_limited_total counter")
	fmt.Fprintf(w, "replaygate_rate_limited_total %d\n", m.rateLimited)
	fmt.Fprintln(w, "# TYPE replaygate_rate_limit_fallback_total counter")
	fmt.Fprintf(w, "replaygate_rate_limit_fallback_total %d\n", m.rateLimitFallback)
	for _, state := range []string{"queued", "running", "succeeded", "failed"} {
		fmt.Fprintf(w, "replaygate_tasks{state=%q} %d\n", state, stateCounts[state])
	}
	writeHistogram(w, "queue_wait", m.queueWait)
	writeHistogram(w, "run", m.runSeconds)
	writeHistogram(w, "task_e2e", m.e2eSeconds)
	fmt.Fprintln(w, "# TYPE replaygate_http_requests_total counter")
	statuses := make([]int, 0, len(m.httpByStatus))
	for status := range m.httpByStatus {
		statuses = append(statuses, status)
	}
	sort.Ints(statuses)
	for _, status := range statuses {
		fmt.Fprintf(w, "replaygate_http_requests_total{status=%q} %d\n", strconv.Itoa(status), m.httpByStatus[status])
	}
}
