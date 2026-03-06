package engine

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/nexus-ops/nexus-ops/internal/config"
	"github.com/nexus-ops/nexus-ops/internal/tools"
)

// benchWorkflow is a minimal single-task workflow used in benchmarks.
const benchWorkflow = `
name: bench
tasks:
  - id: task1
    agent: sre
    prompt: "benchmark task"
    tools: []
`

// benchParallelWorkflow fans out 4 independent tasks.
const benchParallelWorkflow = `
name: bench-parallel
tasks:
  - id: a
    agent: sre
    prompt: "parallel a"
    tools: []
  - id: b
    agent: sre
    prompt: "parallel b"
    tools: []
  - id: c
    agent: sre
    prompt: "parallel c"
    tools: []
  - id: d
    agent: sre
    prompt: "parallel d"
    tools: []
`

// benchDiamondWorkflow is a 4-node diamond: root -> (left, right) -> sink.
const benchDiamondWorkflow = `
name: bench-diamond
tasks:
  - id: root
    agent: sre
    prompt: "root"
    tools: []
  - id: left
    agent: sre
    prompt: "left"
    tools: []
    depends_on: [root]
  - id: right
    agent: sre
    prompt: "right"
    tools: []
    depends_on: [root]
  - id: sink
    agent: sre
    prompt: "sink"
    tools: []
    depends_on: [left, right]
`

var benchCfg = config.OrchestratorConfig{
	MaxConcurrentAgents: 10,
	WorkflowTimeout:     30 * time.Second,
	SchedulerBufferSize: 256,
}

// BenchmarkEngine_SubmitSingleTask measures throughput of submitting
// and completing a single-task workflow end-to-end.
func BenchmarkEngine_SubmitSingleTask(b *testing.B) {
	reg := tools.NewRegistry()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	eng := New(benchCfg, reg, logger)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id, err := eng.SubmitWorkflow(context.Background(), []byte(benchWorkflow))
		if err != nil {
			b.Fatalf("submit: %v", err)
		}
		// Wait for completion.
		for {
			st, _ := eng.GetStatus(id)
			if st.Status == "COMPLETED" || st.Status == "FAILED" {
				break
			}
			time.Sleep(time.Microsecond)
		}
	}
}

// BenchmarkEngine_SubmitParallel measures throughput of a 4-task
// fan-out workflow (all tasks independent).
func BenchmarkEngine_SubmitParallel(b *testing.B) {
	reg := tools.NewRegistry()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	eng := New(benchCfg, reg, logger)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id, err := eng.SubmitWorkflow(context.Background(), []byte(benchParallelWorkflow))
		if err != nil {
			b.Fatalf("submit: %v", err)
		}
		for {
			st, _ := eng.GetStatus(id)
			if st.Status == "COMPLETED" || st.Status == "FAILED" {
				break
			}
			time.Sleep(time.Microsecond)
		}
	}
}

// BenchmarkEngine_SubmitDiamond measures throughput of a 4-node diamond
// DAG workflow (root -> left,right -> sink).
func BenchmarkEngine_SubmitDiamond(b *testing.B) {
	reg := tools.NewRegistry()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	eng := New(benchCfg, reg, logger)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id, err := eng.SubmitWorkflow(context.Background(), []byte(benchDiamondWorkflow))
		if err != nil {
			b.Fatalf("submit: %v", err)
		}
		for {
			st, _ := eng.GetStatus(id)
			if st.Status == "COMPLETED" || st.Status == "FAILED" {
				break
			}
			time.Sleep(time.Microsecond)
		}
	}
}

// BenchmarkEngine_ConcurrentSubmit measures throughput when multiple
// goroutines submit workflows simultaneously.
func BenchmarkEngine_ConcurrentSubmit(b *testing.B) {
	reg := tools.NewRegistry()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	eng := New(benchCfg, reg, logger)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			id, err := eng.SubmitWorkflow(context.Background(), []byte(benchWorkflow))
			if err != nil {
				b.Fatalf("submit: %v", err)
			}
			for {
				st, _ := eng.GetStatus(id)
				if st.Status == "COMPLETED" || st.Status == "FAILED" {
					break
				}
				time.Sleep(time.Microsecond)
			}
		}
	})
}
