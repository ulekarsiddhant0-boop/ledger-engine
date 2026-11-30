package api

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"
)

// Metric describes one application metric in Prometheus text format.
type Metric struct {
	Name    string
	Counter bool
	Value   float64
}

type requestMetric struct {
	route  string
	status int
}

type requestSample struct {
	count   uint64
	seconds float64
}

type httpMetrics struct {
	mu      sync.Mutex
	samples map[requestMetric]requestSample
	extra   func() []Metric
}

func (m *httpMetrics) observe(route string, status int, elapsed time.Duration) {
	key := requestMetric{route, status}
	m.mu.Lock()
	sample := m.samples[key]
	sample.count++
	sample.seconds += elapsed.Seconds()
	m.samples[key] = sample
	m.mu.Unlock()
}

func (m *httpMetrics) serve(w http.ResponseWriter, _ *http.Request) {
	type row struct {
		requestMetric
		requestSample
	}
	m.mu.Lock()
	samples := make([]row, 0, len(m.samples))
	for key, sample := range m.samples {
		samples = append(samples, row{key, sample})
	}
	m.mu.Unlock()
	slices.SortFunc(samples, func(a, b row) int {
		if byRoute := strings.Compare(a.route, b.route); byRoute != 0 {
			return byRoute
		}
		return a.status - b.status
	})
	var body strings.Builder
	body.WriteString("# TYPE ledger_http_requests_total counter\n")
	for _, sample := range samples {
		fmt.Fprintf(&body, "ledger_http_requests_total{route=%q,status=%q} %d\n",
			sample.route, fmt.Sprint(sample.status), sample.count)
	}
	body.WriteString("# TYPE ledger_http_request_duration_seconds summary\n")
	for _, sample := range samples {
		status := fmt.Sprint(sample.status)
		fmt.Fprintf(&body, "ledger_http_request_duration_seconds_sum{route=%q,status=%q} %g\n",
			sample.route, status, sample.seconds)
		fmt.Fprintf(&body, "ledger_http_request_duration_seconds_count{route=%q,status=%q} %d\n",
			sample.route, status, sample.count)
	}
	if m.extra != nil {
		for _, metric := range m.extra() {
			kind := "gauge"
			if metric.Counter {
				kind = "counter"
			}
			fmt.Fprintf(&body, "# TYPE %s %s\n%s %g\n", metric.Name, kind, metric.Name, metric.Value)
		}
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = w.Write([]byte(body.String()))
}
