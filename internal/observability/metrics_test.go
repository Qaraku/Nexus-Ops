package observability

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// ── Counter 测试 ───────────────────────────────────────────

func TestCounterInc(t *testing.T) {
	c := NewCounter("test_counter", "A test counter")
	c.Inc("method", "submit")
	c.Inc("method", "submit")
	c.Inc("method", "status")
	if v := c.Value("method", "submit"); v != 2 {
		t.Fatalf("expected 2, got %d", v)
	}
	if v := c.Value("method", "status"); v != 1 {
		t.Fatalf("expected 1, got %d", v)
	}
	if v := c.Value("method", "unknown"); v != 0 {
		t.Fatalf("expected 0 for unknown label, got %d", v)
	}
}

func TestCounterAdd(t *testing.T) {
	c := NewCounter("test_add", "Test add")
	c.Add(5)
	c.Add(3)
	if v := c.Value(); v != 8 {
		t.Fatalf("expected 8, got %d", v)
	}
}

func TestCounterConcurrent(t *testing.T) {
	c := NewCounter("concurrent_counter", "Concurrent test")
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				c.Inc("worker", "goroutine")
			}
		}()
	}
	wg.Wait()
	if v := c.Value("worker", "goroutine"); v != 10000 {
		t.Fatalf("expected 10000, got %d", v)
	}
}

func TestCounterRender(t *testing.T) {
	c := NewCounter("http_requests_total", "Total HTTP requests")
	c.Inc("method", "GET")
	c.Inc("method", "GET")
	c.Inc("method", "POST")
	var sb strings.Builder
	c.render(&sb)
	output := sb.String()
	if !strings.Contains(output, "# HELP http_requests_total Total HTTP requests") {
		t.Fatalf("missing HELP line in:\n%s", output)
	}
	if !strings.Contains(output, "# TYPE http_requests_total counter") {
		t.Fatalf("missing TYPE line in:\n%s", output)
	}
	if !strings.Contains(output, `http_requests_total{method="GET"} 2`) {
		t.Fatalf("missing GET counter in:\n%s", output)
	}
	if !strings.Contains(output, `http_requests_total{method="POST"} 1`) {
		t.Fatalf("missing POST counter in:\n%s", output)
	}
}

func TestGaugeSetAddAndRender(t *testing.T) {
	g := NewGauge("active_tasks", "Current active tasks")
	g.Set(2, "pool", "global")
	g.Add(-1, "pool", "global")
	if got := g.Value("pool", "global"); got != 1 {
		t.Fatalf("Gauge value = %d, want 1", got)
	}
	var sb strings.Builder
	g.render(&sb)
	if output := sb.String(); !strings.Contains(output, "# TYPE active_tasks gauge") || !strings.Contains(output, `active_tasks{pool="global"} 1`) {
		t.Fatalf("Gauge render = %q", output)
	}
}

// ── Histogram 测试 ─────────────────────────────────────────

func TestHistogramObserve(t *testing.T) {
	h := NewHistogram("request_duration", "Duration", []float64{0.1, 0.5, 1.0})
	h.Observe(0.05)
	h.Observe(0.3)
	h.Observe(0.8)
	h.Observe(2.0)
	if c := h.Count(); c != 4 {
		t.Fatalf("expected count=4, got %d", c)
	}
}

func TestHistogramObserveDuration(t *testing.T) {
	h := NewHistogram("task_duration", "Task duration", DefaultDurationBuckets)
	start := time.Now().Add(-100 * time.Millisecond)
	h.ObserveDuration(start)
	if c := h.Count(); c != 1 {
		t.Fatalf("expected count=1, got %d", c)
	}
}

func TestHistogramRender(t *testing.T) {
	h := NewHistogram("test_hist", "Test histogram", []float64{0.1, 0.5, 1.0})
	h.Observe(0.05)
	h.Observe(0.3)
	h.Observe(0.8)
	var sb strings.Builder
	h.render(&sb)
	output := sb.String()
	if !strings.Contains(output, "# TYPE test_hist histogram") {
		t.Fatalf("missing TYPE line in:\n%s", output)
	}
	if !strings.Contains(output, `test_hist_bucket{le="0.1"} 1`) {
		t.Fatalf("missing bucket le=0.1 in:\n%s", output)
	}
	if !strings.Contains(output, `test_hist_bucket{le="0.5"} 2`) {
		t.Fatalf("missing bucket le=0.5 in:\n%s", output)
	}
	if !strings.Contains(output, `test_hist_bucket{le="1"} 3`) {
		t.Fatalf("missing bucket le=1 in:\n%s", output)
	}
	if !strings.Contains(output, `test_hist_bucket{le="+Inf"} 3`) {
		t.Fatalf("missing bucket le=+Inf in:\n%s", output)
	}
	if !strings.Contains(output, "test_hist_count 3") {
		t.Fatalf("missing count in:\n%s", output)
	}
}

func TestHistogramLabeled(t *testing.T) {
	h := NewHistogram("labeled_hist", "Labeled", []float64{1.0, 5.0})
	h.Observe(0.5, "tool", "shell")
	h.Observe(3.0, "tool", "shell")
	h.Observe(0.1, "tool", "metrics")
	if c := h.Count("tool", "shell"); c != 2 {
		t.Fatalf("expected shell count=2, got %d", c)
	}
	if c := h.Count("tool", "metrics"); c != 1 {
		t.Fatalf("expected metrics count=1, got %d", c)
	}
}

func TestHistogramConcurrent(t *testing.T) {
	h := NewHistogram("concurrent_hist", "Concurrent", DefaultDurationBuckets)
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				h.Observe(0.01, "worker", "goroutine")
			}
		}()
	}
	wg.Wait()
	if c := h.Count("worker", "goroutine"); c != 5000 {
		t.Fatalf("expected 5000, got %d", c)
	}
}

// ── Registry + Handler 测试 ────────────────────────────────

func TestRegistryHandler(t *testing.T) {
	r := NewRegistry()
	c := r.MustRegisterCounter("reg_counter", "A counter")
	h := r.MustRegisterHistogram("reg_hist", "A histogram", []float64{1.0})
	c.Inc("label", "val")
	h.Observe(0.5)

	handler := r.Handler()
	rr := httptest.NewRecorder()
	handler(rr, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}
	body := rr.Body.String()
	if !strings.Contains(body, "reg_counter") {
		t.Fatalf("missing counter in response:\n%s", body)
	}
	if !strings.Contains(body, "reg_hist") {
		t.Fatalf("missing histogram in response:\n%s", body)
	}
	if ct := rr.Header().Get("Content-Type"); !strings.Contains(ct, "text/plain") {
		t.Fatalf("unexpected Content-Type: %s", ct)
	}
}

// ── EngineMetrics 测试 ─────────────────────────────────────

func TestNewEngineMetrics(t *testing.T) {
	m := NewEngineMetrics()
	if m.Registry == nil {
		t.Fatal("Registry is nil")
	}
	if m.WorkflowsSubmitted == nil {
		t.Fatal("WorkflowsSubmitted is nil")
	}
	if m.WorkflowDuration == nil {
		t.Fatal("WorkflowDuration is nil")
	}
	if m.ToolInvocations == nil {
		t.Fatal("ToolInvocations is nil")
	}
	if m.ActiveWorkflows == nil || m.GlobalTaskSlotsInUse == nil || m.GlobalTaskSlotsWaiting == nil {
		t.Fatal("expected Engine gauge metrics")
	}

	// 校验指标可被正常渲染输出。
	handler := m.Registry.Handler()
	rr := httptest.NewRecorder()
	handler(rr, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}
	body := rr.Body.String()
	if !strings.Contains(body, "nexus_workflows_submitted_total") {
		t.Fatalf("missing nexus_workflows_submitted_total:\n%s", body)
	}
	if !strings.Contains(body, "nexus_task_duration_seconds") {
		t.Fatalf("missing nexus_task_duration_seconds:\n%s", body)
	}
	if !strings.Contains(body, "nexus_global_task_slots_in_use") {
		t.Fatalf("missing nexus_global_task_slots_in_use:\n%s", body)
	}
}

// ── labelsKey 测试 ─────────────────────────────────────────

func TestLabelsKey(t *testing.T) {
	tests := []struct {
		input    []string
		expected string
	}{
		{nil, ""},
		{[]string{"method"}, ""},
		{[]string{"method", "GET"}, `method="GET"`},
		{[]string{"method", "GET", "status", "200"}, `method="GET",status="200"`},
	}
	for _, tt := range tests {
		got := labelsKey(tt.input)
		if got != tt.expected {
			t.Errorf("labelsKey(%v) = %q, want %q", tt.input, got, tt.expected)
		}
	}
}
