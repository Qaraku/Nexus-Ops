package observability

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// BenchmarkCounter_Inc 测量单 goroutine 下计数器自增吞吐。
func BenchmarkCounter_Inc(b *testing.B) {
	c := NewCounter("bench_counter", "Benchmark counter")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.Inc("method", "submit")
	}
}

// BenchmarkCounter_IncParallel 测量高并发场景下计数器自增吞吐（竞争压测）。
func BenchmarkCounter_IncParallel(b *testing.B) {
	c := NewCounter("bench_counter_par", "Benchmark parallel counter")
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			c.Inc("worker", "goroutine")
		}
	})
}

// BenchmarkHistogram_Observe 测量单 goroutine 下直方图观测吞吐。
func BenchmarkHistogram_Observe(b *testing.B) {
	h := NewHistogram("bench_hist", "Benchmark histogram", DefaultDurationBuckets)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		h.Observe(0.042, "method", "execute")
	}
}

// BenchmarkHistogram_ObserveParallel 测量高并发场景下直方图观测吞吐。
func BenchmarkHistogram_ObserveParallel(b *testing.B) {
	h := NewHistogram("bench_hist_par", "Benchmark parallel histogram", DefaultDurationBuckets)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			h.Observe(0.042, "worker", "goroutine")
		}
	})
}

// BenchmarkRegistry_Handler 测量导出全部指标为 Prometheus 文本格式的开销，
// 用于模拟 /metrics 抓取成本。
func BenchmarkRegistry_Handler(b *testing.B) {
	m := NewEngineMetrics()

	// 先灌入接近真实场景的数据量。
	for i := 0; i < 1000; i++ {
		m.WorkflowsSubmitted.Inc("status", "ok")
		m.WorkflowsCompleted.Inc("status", "completed")
		m.TasksExecuted.Inc("status", "success")
		m.ToolInvocations.Inc("tool", "shell", "result", "ok")
		m.ToolInvocations.Inc("tool", "log_analyzer", "result", "ok")
		m.GRPCRequests.Inc("method", "SubmitWorkflow")
		m.GRPCRequests.Inc("method", "GetWorkflowStatus")
		m.WorkflowDuration.Observe(0.5)
		m.TaskDuration.Observe(0.1, "task", "sre")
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

// BenchmarkCounter_HighCardinalityLabels 测量高基数标签场景下计数器性能。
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

// BenchmarkEngineMetrics_MixedWorkload 模拟更接近真实业务的混合负载，
// 同时包含计数器累加和直方图观测。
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

	// 并发混合负载后做一次导出，验证数据结构未损坏。
	rr := httptest.NewRecorder()
	m.Registry.Handler()(rr, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rr.Code != http.StatusOK {
		b.Fatalf("expected 200, got %d", rr.Code)
	}
}
