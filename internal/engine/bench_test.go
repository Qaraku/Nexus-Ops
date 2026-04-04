package engine

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/nexus-ops/nexus-ops/internal/config"
	"github.com/nexus-ops/nexus-ops/internal/tools"
)

type benchStubTool struct{ name string }

func (t benchStubTool) Name() string        { return t.name }
func (t benchStubTool) Description() string { return "stub tool" }
func (t benchStubTool) Execute(_ context.Context, input json.RawMessage) (json.RawMessage, error) {
	return input, nil
}

// benchWorkflow is a minimal single-task workflow used in benchmarks.
const benchWorkflow = `
name: bench
tasks:
  - id: task1
		type: shell
		payload:
			command: "uptime"
`

// benchParallelWorkflow fans out 4 independent tasks.
const benchParallelWorkflow = `
name: bench-parallel
tasks:
  - id: a
		type: shell
		payload:
			command: "uptime"
  - id: b
		type: shell
		payload:
			command: "uptime"
  - id: c
		type: shell
		payload:
			command: "uptime"
  - id: d
		type: shell
		payload:
			command: "uptime"
`

// benchDiamondWorkflow is a 4-node diamond: root -> (left, right) -> sink.
const benchDiamondWorkflow = `
name: bench-diamond
tasks:
  - id: root
		type: shell
		payload:
			command: "uptime"
  - id: left
		type: shell
		payload:
			command: "uptime"
    depends_on: [root]
  - id: right
		type: shell
		payload:
			command: "uptime"
    depends_on: [root]
  - id: sink
		type: shell
		payload:
			command: "uptime"
    depends_on: [left, right]
`

var benchCfg = config.OrchestratorConfig{
	MaxConcurrentTasks:  10,
	WorkflowTimeout:     30 * time.Second,
	TaskTimeout:         30 * time.Second,
	SchedulerBufferSize: 256,
}

// BenchmarkEngine_SubmitSingleTask measures throughput of submitting
// and completing a single-task workflow end-to-end.
func BenchmarkEngine_SubmitSingleTask(b *testing.B) {
	reg := tools.NewRegistry()
	reg.Register(benchStubTool{name: "shell"})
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
	reg.Register(benchStubTool{name: "shell"})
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
	reg.Register(stubTool{name: "shell"})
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
	reg.Register(stubTool{name: "shell"})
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
