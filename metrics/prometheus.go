package metrics

import (
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Recorder holds all Prometheus metrics and a latency histogram
// for per-endpoint p50/p95/p99 computation.
type Recorder struct {
	allowTotal *prometheus.CounterVec
	denyTotal  *prometheus.CounterVec
	latency    *prometheus.HistogramVec

	// In-memory latency samples for percentile calculation
	mu      sync.Mutex
	samples map[string][]float64
}

// NewRecorder registers all metrics with the default Prometheus registry.
func NewRecorder() *Recorder {
	return &Recorder{
		allowTotal: promauto.NewCounterVec(prometheus.CounterOpts{
			Name: "ratelimit_allow_total",
			Help: "Total number of allowed requests per endpoint.",
		}, []string{"endpoint"}),

		denyTotal: promauto.NewCounterVec(prometheus.CounterOpts{
			Name: "ratelimit_deny_total",
			Help: "Total number of denied requests per endpoint.",
		}, []string{"endpoint"}),

		latency: promauto.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "ratelimit_check_duration_ms",
			Help:    "Rate limit check latency in milliseconds.",
			Buckets: []float64{0.1, 0.5, 1, 2, 5, 10, 25, 50, 100},
		}, []string{"endpoint"}),

		samples: make(map[string][]float64),
	}
}

// RecordAllow increments the allow counter and records latency.
func (r *Recorder) RecordAllow(endpoint string, latency time.Duration) {
	r.allowTotal.WithLabelValues(endpoint).Inc()
	ms := float64(latency.Nanoseconds()) / 1e6
	r.latency.WithLabelValues(endpoint).Observe(ms)
	r.appendSample(endpoint, ms)
}

// RecordDeny increments the deny counter and records latency.
func (r *Recorder) RecordDeny(endpoint string, latency time.Duration) {
	r.denyTotal.WithLabelValues(endpoint).Inc()
	ms := float64(latency.Nanoseconds()) / 1e6
	r.latency.WithLabelValues(endpoint).Observe(ms)
	r.appendSample(endpoint, ms)
}

// Percentiles returns p50, p95, and p99 latency in milliseconds
// for the given endpoint based on the last 1000 samples.
func (r *Recorder) Percentiles(endpoint string) (p50, p95, p99 float64) {
	r.mu.Lock()
	samples := append([]float64{}, r.samples[endpoint]...)
	r.mu.Unlock()

	if len(samples) == 0 {
		return 0, 0, 0
	}

	sorted := sortedCopy(samples)
	return percentile(sorted, 50), percentile(sorted, 95), percentile(sorted, 99)
}

func (r *Recorder) appendSample(endpoint string, ms float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.samples[endpoint]
	s = append(s, ms)
	// Keep last 1000 samples to bound memory
	if len(s) > 1000 {
		s = s[len(s)-1000:]
	}
	r.samples[endpoint] = s
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted)-1) * p / 100)
	return sorted[idx]
}

func sortedCopy(s []float64) []float64 {
	c := append([]float64{}, s...)
	// Simple insertion sort — samples are nearly sorted in practice
	for i := 1; i < len(c); i++ {
		for j := i; j > 0 && c[j] < c[j-1]; j-- {
			c[j], c[j-1] = c[j-1], c[j]
		}
	}
	return c
}
