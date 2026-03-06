// Package observability provides application-level Prometheus metrics
// for the Nexus-Ops engine. It implements counters and histograms using
// pure Go (sync/atomic + mutex) and exposes them on a /metrics HTTP
// endpoint in Prometheus text exposition format — no external dependency.
package observability

import (
	"fmt"
	"math"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// ──────────────────────────────────────────────────────────────
// Counter
// ──────────────────────────────────────────────────────────────

// Counter is a monotonically increasing counter.
type Counter struct {
	name   string
	help   string
	mu     sync.RWMutex
	values map[string]*atomic.Int64 // label-set key → value
}

// NewCounter creates a new Counter metric.
func NewCounter(name, help string) *Counter {
	return &Counter{
		name:   name,
		help:   help,
		values: make(map[string]*atomic.Int64),
	}
}

// Inc increments the counter by 1 for the given label values.
// Labels must be provided as alternating key, value strings.
func (c *Counter) Inc(labels ...string) {
	c.Add(1, labels...)
}

// Add adds the given delta to the counter.
func (c *Counter) Add(delta int64, labels ...string) {
	key := labelsKey(labels)
	c.mu.RLock()
	v, ok := c.values[key]
	c.mu.RUnlock()

	if ok {
		v.Add(delta)
		return
	}

	c.mu.Lock()
	if v, ok = c.values[key]; ok {
		c.mu.Unlock()
		v.Add(delta)
		return
	}
	v = &atomic.Int64{}
	v.Add(delta)
	c.values[key] = v
	c.mu.Unlock()
}

// Value returns the current count for the given label set.
func (c *Counter) Value(labels ...string) int64 {
	key := labelsKey(labels)
	c.mu.RLock()
	defer c.mu.RUnlock()
	if v, ok := c.values[key]; ok {
		return v.Load()
	}
	return 0
}

// render outputs Prometheus text format lines.
func (c *Counter) render(sb *strings.Builder) {
	fmt.Fprintf(sb, "# HELP %s %s\n", c.name, c.help)
	fmt.Fprintf(sb, "# TYPE %s counter\n", c.name)
	c.mu.RLock()
	defer c.mu.RUnlock()

	keys := sortedKeys(c.values)
	for _, k := range keys {
		v := c.values[k]
		if k == "" {
			fmt.Fprintf(sb, "%s %d\n", c.name, v.Load())
		} else {
			fmt.Fprintf(sb, "%s{%s} %d\n", c.name, k, v.Load())
		}
	}
}

// ──────────────────────────────────────────────────────────────
// Histogram
// ──────────────────────────────────────────────────────────────

// DefaultDurationBuckets are default latency buckets in seconds.
var DefaultDurationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

// Histogram tracks the distribution of observed values across buckets.
type Histogram struct {
	name    string
	help    string
	buckets []float64

	mu      sync.RWMutex
	entries map[string]*histEntry // label-set key → entry
}

type histEntry struct {
	count   atomic.Int64
	sum     atomic.Int64 // stored as float64 bits via math.Float64bits
	buckets []atomic.Int64
}

// NewHistogram creates a Histogram with the given buckets.
func NewHistogram(name, help string, buckets []float64) *Histogram {
	sorted := make([]float64, len(buckets))
	copy(sorted, buckets)
	sort.Float64s(sorted)
	return &Histogram{
		name:    name,
		help:    help,
		buckets: sorted,
		entries: make(map[string]*histEntry),
	}
}

// Observe records a value for the given label set.
func (h *Histogram) Observe(value float64, labels ...string) {
	key := labelsKey(labels)
	entry := h.getOrCreate(key)

	entry.count.Add(1)
	addFloat64(&entry.sum, value)

	// Increment only the tightest matching bucket (non-cumulative storage).
	// The render method computes the cumulative sums.
	for i, b := range h.buckets {
		if value <= b {
			entry.buckets[i].Add(1)
			return
		}
	}
	// Value exceeds all buckets; counted only in +Inf (via entry.count).
}

// ObserveDuration is a convenience for timing operations.
func (h *Histogram) ObserveDuration(start time.Time, labels ...string) {
	h.Observe(time.Since(start).Seconds(), labels...)
}

// Count returns the total observation count for the given label set.
func (h *Histogram) Count(labels ...string) int64 {
	key := labelsKey(labels)
	h.mu.RLock()
	defer h.mu.RUnlock()
	if e, ok := h.entries[key]; ok {
		return e.count.Load()
	}
	return 0
}

func (h *Histogram) getOrCreate(key string) *histEntry {
	h.mu.RLock()
	e, ok := h.entries[key]
	h.mu.RUnlock()
	if ok {
		return e
	}

	h.mu.Lock()
	if e, ok = h.entries[key]; ok {
		h.mu.Unlock()
		return e
	}
	e = &histEntry{
		buckets: make([]atomic.Int64, len(h.buckets)),
	}
	h.entries[key] = e
	h.mu.Unlock()
	return e
}

// render outputs Prometheus text format lines.
func (h *Histogram) render(sb *strings.Builder) {
	fmt.Fprintf(sb, "# HELP %s %s\n", h.name, h.help)
	fmt.Fprintf(sb, "# TYPE %s histogram\n", h.name)
	h.mu.RLock()
	defer h.mu.RUnlock()

	keys := sortedHistKeys(h.entries)
	for _, k := range keys {
		e := h.entries[k]
		labelPrefix := k
		if labelPrefix != "" {
			labelPrefix += ","
		}
		var cumulative int64
		for i, b := range h.buckets {
			cumulative += e.buckets[i].Load()
			fmt.Fprintf(sb, "%s_bucket{%sle=\"%g\"} %d\n", h.name, labelPrefix, b, cumulative)
		}
		fmt.Fprintf(sb, "%s_bucket{%sle=\"+Inf\"} %d\n", h.name, labelPrefix, e.count.Load())

		sum := math.Float64frombits(uint64(e.sum.Load()))
		if k == "" {
			fmt.Fprintf(sb, "%s_sum %g\n", h.name, sum)
			fmt.Fprintf(sb, "%s_count %d\n", h.name, e.count.Load())
		} else {
			fmt.Fprintf(sb, "%s_sum{%s} %g\n", h.name, k, sum)
			fmt.Fprintf(sb, "%s_count{%s} %d\n", h.name, k, e.count.Load())
		}
	}
}

// ──────────────────────────────────────────────────────────────
// Registry + HTTP handler
// ──────────────────────────────────────────────────────────────

// metric is a renderable metric.
type metric interface {
	render(sb *strings.Builder)
}

// Registry collects metrics and renders them for /metrics.
type Registry struct {
	mu      sync.RWMutex
	metrics []metric
}

// NewRegistry creates a metric registry.
func NewRegistry() *Registry {
	return &Registry{}
}

// MustRegisterCounter creates, registers, and returns a Counter.
func (r *Registry) MustRegisterCounter(name, help string) *Counter {
	c := NewCounter(name, help)
	r.mu.Lock()
	r.metrics = append(r.metrics, c)
	r.mu.Unlock()
	return c
}

// MustRegisterHistogram creates, registers, and returns a Histogram.
func (r *Registry) MustRegisterHistogram(name, help string, buckets []float64) *Histogram {
	h := NewHistogram(name, help, buckets)
	r.mu.Lock()
	r.metrics = append(r.metrics, h)
	r.mu.Unlock()
	return h
}

// Handler returns an http.HandlerFunc that writes all registered
// metrics in Prometheus text exposition format.
func (r *Registry) Handler() http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		var sb strings.Builder

		r.mu.RLock()
		for _, m := range r.metrics {
			m.render(&sb)
		}
		r.mu.RUnlock()

		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(sb.String()))
	}
}

// ──────────────────────────────────────────────────────────────
// Helpers
// ──────────────────────────────────────────────────────────────

// labelsKey converts alternating key-value pairs to a Prometheus label string.
// e.g., "method", "submit" → `method="submit"`
func labelsKey(labels []string) string {
	if len(labels) == 0 || len(labels)%2 != 0 {
		return ""
	}
	parts := make([]string, 0, len(labels)/2)
	for i := 0; i < len(labels); i += 2 {
		parts = append(parts, fmt.Sprintf("%s=%q", labels[i], labels[i+1]))
	}
	return strings.Join(parts, ",")
}

// addFloat64 atomically adds delta to an atomic int64 storing float64 bits.
func addFloat64(a *atomic.Int64, delta float64) {
	for {
		old := a.Load()
		newVal := math.Float64frombits(uint64(old)) + delta
		if a.CompareAndSwap(old, int64(math.Float64bits(newVal))) {
			return
		}
	}
}

func sortedKeys[V any](m map[string]*V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func sortedHistKeys(m map[string]*histEntry) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
