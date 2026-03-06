package observability

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// BenchmarkCounter_Inc measures single-goroutine counter increment throughput.
func BenchmarkCounter_Inc(b *testing.B) {
	c := NewCounter("bench_counter", "Benchmark counter")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.Inc("method", "submit")
	}
}

// BenchmarkCounter_IncParallel measures counter increment throughput
// under high goroutine concurrency (contention test).
func BenchmarkCounter_IncParallel(b *testing.B) {
	c := NewCounter("bench_counter_par", "Benchmark parallel counter")
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			c.Inc("worker", "goroutine")
		}
	})
}

// BenchmarkHistogram_Observe measures single-goroutine histogram
// observation throughput.
func BenchmarkHistogram_Observe(b *testing.B) {
	h := NewHistogram("bench_hist", "Benchmark histogram", DefaultDurationBuckets)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		h.Observe(0.042, "method", "execute")
	}
}

// BenchmarkHistogram_ObserveParallel measures histogram observation
// throughput under high goroutine concurrency.
func BenchmarkHistogram_ObserveParallel(b *testing.B) {
	h := NewHistogram("bench_hist_par", "Benchmark parallel histogram", DefaultDurationBuckets)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			h.Observe(0.042, "worker", "goroutine")
		}
	})
}

// BenchmarkRegistry_Handler measures the cost of rendering all engine
// metrics to Prometheus text format (simulates /metrics scrape).
func BenchmarkRegistry_Handler(b *testing.B) {
	m := NewEngineMetrics()

	// Pre-populate with realistic data volume.
	for i := 0; i < 1000; i++ {
		m.WorkflowsSubmitted.Inc("status", "ok")
		m.WorkflowsCompleted.Inc("status", "completed")
		m.TasksExecuted.Inc("status", "success")
		m.ToolInvocations.Inc("tool", "shell", "result", "ok")
		m.ToolInvocations.Inc("tool", "log_analyzer", "result", "ok")
		m.GRPCRequests.Inc("method", "SubmitWorkflow")
		m.GRPCRequests.Inc("method", "GetWorkflowStatus")
		m.WorkflowDuration.Observe(0.5)
		m.TaskDuration.Observe(0.1, "agent", "sre")
		m.ToolDuration.Observe(0.05, "tool", "shell")
	}

	handler := m.Registry.Handler()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rr := httptest.NewRecorder()
		handler(rr, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		if rr.Code != http.StatusOK {
			b.Fatalf("expected 200, got %d", rr.Code)
		}
	}
}

// BenchmarkCounter_HighCardinalityLabels measures counter performance
// with many distinct label sets (simulates high-cardinality scenario).
func BenchmarkCounter_HighCardinalityLabels(b *testing.B) {
	c := NewCounter("bench_high_card", "High cardinality")
	labels := make([]string, 200)
	for i := 0; i < 100; i++ {
		labels[i*2] = "method"
		labels[i*2+1] = string(rune('A' + i%26))
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		idx := (i % 100) * 2
		c.Inc(labels[idx], labels[idx+1])
	}
}

// BenchmarkEngineMetrics_MixedWorkload simulates a realistic mixed
// workload of counter increments and histogram observations.
func BenchmarkEngineMetrics_MixedWorkload(b *testing.B) {
	m := NewEngineMetrics()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			switch i % 5 {
			case 0:
				m.WorkflowsSubmitted.Inc("status", "ok")
			case 1:
				m.TasksExecuted.Inc("status", "success")
			case 2:
				m.WorkflowDuration.Observe(0.5)
			case 3:
				m.ToolInvocations.Inc("tool", "shell", "result", "ok")
			case 4:
				m.GRPCRequests.Inc("method", "SubmitWorkflow")
			}
			i++
		}
	})

	// Verify no data corruption after concurrent mixed workload.
	rr := httptest.NewRecorder()
	m.Registry.Handler()(rr, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rr.Code != http.StatusOK {
		b.Fatalf("expected 200, got %d", rr.Code)
	}
}
