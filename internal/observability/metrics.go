// Package observability 提供 Nexus-Ops 的应用级 Prometheus 指标能力。
// 该实现使用纯 Go（sync/atomic + mutex）构建 Counter 与 Histogram，
// 并通过 /metrics 端点导出 Prometheus 文本格式指标。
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

// Counter 表示单调递增计数器。
type Counter struct {
	name   string
	help   string
	mu     sync.RWMutex
	values map[string]*atomic.Int64 // label 集键 -> 当前值
}

// NewCounter 创建 Counter 指标。
func NewCounter(name, help string) *Counter {
	return &Counter{
		name:   name,
		help:   help,
		values: make(map[string]*atomic.Int64),
	}
}

// Inc 将计数器加 1。
// labels 需按 key,value 交替传入。
func (c *Counter) Inc(labels ...string) {
	c.Add(1, labels...)
}

// Add 将计数器增加指定增量。
func (c *Counter) Add(delta int64, labels ...string) {
	key := labelsKey(labels)
	c.mu.RLock()
	v, ok := c.values[key]
	c.mu.RUnlock()

	if ok {
		v.Add(delta)
		return
	}

	// 双重检查，减少写锁竞争。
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

// Value 返回指定 label 集当前值。
func (c *Counter) Value(labels ...string) int64 {
	key := labelsKey(labels)
	c.mu.RLock()
	defer c.mu.RUnlock()
	if v, ok := c.values[key]; ok {
		return v.Load()
	}
	return 0
}

// render 输出 Prometheus 文本格式内容。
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
// Gauge
// ──────────────────────────────────────────────────────────────

// Gauge represents an instantaneous value that may increase or decrease,
// unlike Counter which is reserved for monotonic totals.
type Gauge struct {
	name   string
	help   string
	mu     sync.RWMutex
	values map[string]*atomic.Int64
}

// NewGauge creates a gauge metric.
func NewGauge(name, help string) *Gauge {
	return &Gauge{name: name, help: help, values: make(map[string]*atomic.Int64)}
}

// Set stores the current value for a label set.
func (g *Gauge) Set(value int64, labels ...string) {
	g.value(labels).Store(value)
}

// Add changes the current value for a label set.
func (g *Gauge) Add(delta int64, labels ...string) {
	g.value(labels).Add(delta)
}

// Inc increments the current value by one.
func (g *Gauge) Inc(labels ...string) {
	g.Add(1, labels...)
}

// Value returns the current value for a label set.
func (g *Gauge) Value(labels ...string) int64 {
	key := labelsKey(labels)
	g.mu.RLock()
	defer g.mu.RUnlock()
	if value, ok := g.values[key]; ok {
		return value.Load()
	}
	return 0
}

func (g *Gauge) value(labels []string) *atomic.Int64 {
	key := labelsKey(labels)
	g.mu.RLock()
	value, ok := g.values[key]
	g.mu.RUnlock()
	if ok {
		return value
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if value, ok = g.values[key]; ok {
		return value
	}
	value = &atomic.Int64{}
	g.values[key] = value
	return value
}

func (g *Gauge) render(sb *strings.Builder) {
	fmt.Fprintf(sb, "# HELP %s %s\n", g.name, g.help)
	fmt.Fprintf(sb, "# TYPE %s gauge\n", g.name)
	g.mu.RLock()
	defer g.mu.RUnlock()
	for _, key := range sortedKeys(g.values) {
		value := g.values[key]
		if key == "" {
			fmt.Fprintf(sb, "%s %d\n", g.name, value.Load())
		} else {
			fmt.Fprintf(sb, "%s{%s} %d\n", g.name, key, value.Load())
		}
	}
}

// ──────────────────────────────────────────────────────────────
// Histogram
// ──────────────────────────────────────────────────────────────

// DefaultDurationBuckets 是默认耗时桶（单位：秒）。
var DefaultDurationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

// Histogram 记录观测值在各桶中的分布。
type Histogram struct {
	name    string
	help    string
	buckets []float64

	mu      sync.RWMutex
	entries map[string]*histEntry // label 集键 -> 桶统计条目
}

type histEntry struct {
	count   atomic.Int64
	sum     atomic.Int64 // 以 float64 位模式保存，便于原子更新
	buckets []atomic.Int64
}

// NewHistogram 使用给定桶创建 Histogram。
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

// Observe 记录一个观测值。
func (h *Histogram) Observe(value float64, labels ...string) {
	key := labelsKey(labels)
	entry := h.getOrCreate(key)

	entry.count.Add(1)
	addFloat64(&entry.sum, value)

	// 仅增加首个命中的桶（内部采用非累计存储）。
	// 在 render 阶段再生成 Prometheus 需要的累计桶值。
	for i, b := range h.buckets {
		if value <= b {
			entry.buckets[i].Add(1)
			return
		}
	}
	// 超过所有桶上界时，仅体现在 +Inf 桶（由 count 体现）。
}

// ObserveDuration 是耗时观测便捷方法。
func (h *Histogram) ObserveDuration(start time.Time, labels ...string) {
	h.Observe(time.Since(start).Seconds(), labels...)
}

// Count 返回指定 label 集的观测总数。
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

	// 双重检查，减少写锁竞争。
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

// render 输出 Prometheus 文本格式内容。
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

// metric 表示可渲染指标。
type metric interface {
	render(sb *strings.Builder)
}

// Registry 负责收集指标并导出 /metrics 内容。
type Registry struct {
	mu      sync.RWMutex
	metrics []metric
}

// NewRegistry 创建指标注册表。
func NewRegistry() *Registry {
	return &Registry{}
}

// MustRegisterCounter 创建、注册并返回 Counter。
func (r *Registry) MustRegisterCounter(name, help string) *Counter {
	c := NewCounter(name, help)
	r.mu.Lock()
	r.metrics = append(r.metrics, c)
	r.mu.Unlock()
	return c
}

// MustRegisterGauge creates, registers and returns Gauge.
func (r *Registry) MustRegisterGauge(name, help string) *Gauge {
	g := NewGauge(name, help)
	r.mu.Lock()
	r.metrics = append(r.metrics, g)
	r.mu.Unlock()
	return g
}

// MustRegisterHistogram 创建、注册并返回 Histogram。
func (r *Registry) MustRegisterHistogram(name, help string, buckets []float64) *Histogram {
	h := NewHistogram(name, help, buckets)
	r.mu.Lock()
	r.metrics = append(r.metrics, h)
	r.mu.Unlock()
	return h
}

// Handler 返回 HTTP 处理函数，
// 以 Prometheus 文本格式输出全部已注册指标。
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

// labelsKey 将 key,value 交替数组转换为 Prometheus 标签串。
// 例如：method,submit -> method="submit"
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

// addFloat64 对“以位模式存储的 float64”执行原子加法。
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
