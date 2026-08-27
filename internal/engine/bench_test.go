package engine

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/nexus-ops/nexus-ops/internal/config"
	"github.com/nexus-ops/nexus-ops/internal/repository"
)

const benchWorkflow = `
name: bench
tasks:
  - id: task1
    script: "uptime"
`

const benchParallelWorkflow = `
name: bench-parallel
tasks:
  - id: a
    script: "uptime"
  - id: b
    script: "uptime"
  - id: c
    script: "uptime"
  - id: d
    script: "uptime"
`

const benchDiamondWorkflow = `
name: bench-diamond
tasks:
  - id: root
    script: "uptime"
  - id: left
    script: "uptime"
    depends_on: [root]
  - id: right
    script: "uptime"
    depends_on: [root]
  - id: sink
    script: "uptime"
    depends_on: [left, right]
`

var (
	benchWorkflowYAML         = strings.ReplaceAll(benchWorkflow, "\t", "  ")
	benchParallelWorkflowYAML = strings.ReplaceAll(benchParallelWorkflow, "\t", "  ")
	benchDiamondWorkflowYAML  = strings.ReplaceAll(benchDiamondWorkflow, "\t", "  ")
)

var benchCfg = config.OrchestratorConfig{
	MaxConcurrentTasks:  10,
	WorkflowTimeout:     30 * time.Second,
	TaskTimeout:         30 * time.Second,
	SchedulerBufferSize: 256,
}

func BenchmarkEngine_SubmitSingleTask(b *testing.B) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	eng := New(benchCfg, logger)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id, err := eng.SubmitWorkflow(context.Background(), []byte(benchWorkflowYAML))
		if err != nil {
			b.Fatalf("submit: %v", err)
		}
		for {
			st, _ := eng.GetStatus(id)
			if st.Status == "SUCCEEDED" || st.Status == "FAILED" {
				break
			}
			time.Sleep(time.Microsecond)
		}
	}
}

func BenchmarkEngine_SubmitParallel(b *testing.B) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	eng := New(benchCfg, logger)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id, err := eng.SubmitWorkflow(context.Background(), []byte(benchParallelWorkflowYAML))
		if err != nil {
			b.Fatalf("submit: %v", err)
		}
		for {
			st, _ := eng.GetStatus(id)
			if st.Status == "SUCCEEDED" || st.Status == "FAILED" {
				break
			}
			time.Sleep(time.Microsecond)
		}
	}
}

func BenchmarkEngine_SubmitDiamond(b *testing.B) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	eng := New(benchCfg, logger)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id, err := eng.SubmitWorkflow(context.Background(), []byte(benchDiamondWorkflowYAML))
		if err != nil {
			b.Fatalf("submit: %v", err)
		}
		for {
			st, _ := eng.GetStatus(id)
			if st.Status == "SUCCEEDED" || st.Status == "FAILED" {
				break
			}
			time.Sleep(time.Microsecond)
		}
	}
}

func BenchmarkEngine_ConcurrentSubmit(b *testing.B) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	eng := New(benchCfg, logger)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			var (
				id  string
				err error
			)
			for {
				id, err = eng.SubmitWorkflow(context.Background(), []byte(benchWorkflowYAML))
				if err == nil {
					break
				}
				if errors.Is(err, repository.ErrVersionConflict) || strings.Contains(err.Error(), "already exists") {
					time.Sleep(10 * time.Microsecond)
					continue
				}
				b.Fatalf("submit: %v", err)
			}
			for {
				st, _ := eng.GetStatus(id)
				if st.Status == "SUCCEEDED" || st.Status == "FAILED" {
					break
				}
				time.Sleep(time.Microsecond)
			}
		}
	})
}