package engine_test

import (
	"context"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nexus-ops/nexus-ops/internal/config"
	"github.com/nexus-ops/nexus-ops/internal/engine"
	"github.com/nexus-ops/nexus-ops/pkg/types"
)

func TestIntegration_RealTools(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	cfg := config.OrchestratorConfig{
		MaxConcurrentTasks:  5,
		WorkflowTimeout:     30 * time.Second,
		TaskTimeout:         10 * time.Second,
		SchedulerBufferSize: 200,
	}

	eng := engine.New(cfg, logger)

	workflow := `
name: integration-health-check
tasks:
  - id: check-disk
    script: "df -h"
  - id: read-info
    script: "uptime"
    depends_on: [check-disk]
`

	id, err := eng.SubmitWorkflow(context.Background(), []byte(strings.ReplaceAll(workflow, "\t", "  ")))
	if err != nil {
		t.Fatalf("SubmitWorkflow: %v", err)
	}

	ch, cancel, err := eng.Subscribe(id)
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer cancel()

	var events []types.ExecutionEvent
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for ev := range ch {
			events = append(events, ev)
		}
	}()
	wg.Wait()

	state, err := eng.GetStatus(id)
	if err != nil {
		t.Fatalf("GetStatus: %v", err)
	}
	if state.Status != types.WorkflowSucceeded {
		t.Fatalf("expected SUCCEEDED, got %s (error: %s)", state.Status, state.Error)
	}
	if len(state.Results) != 2 {
		t.Fatalf("expected 2 results, got %d", len(state.Results))
	}

	for _, r := range state.Results {
		if !r.Success {
			t.Errorf("task %s failed: %s", r.TaskID, r.Error)
			continue
		}
		if r.Output == "" {
			t.Errorf("task %s has empty output", r.TaskID)
			continue
		}

		t.Logf("Task %s output (%d bytes): %.200s...", r.TaskID, len(r.Output), r.Output)
	}

	if len(events) < 6 {
		t.Errorf("expected >= 6 events, got %d", len(events))
	}

	t.Logf("Total events: %d", len(events))
	for i, ev := range events {
		if i < 15 {
			t.Logf("  [%s] %s: %s", ev.TaskID, ev.Kind, ev.Content[:min(80, len(ev.Content))])
		}
	}
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
