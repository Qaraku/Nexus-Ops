package engine

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nexus-ops/nexus-ops/internal/config"
	"github.com/nexus-ops/nexus-ops/pkg/types"
)

var testCfg = config.OrchestratorConfig{
	MaxConcurrentTasks:  5,
	WorkflowTimeout:     10 * time.Second,
	TaskTimeout:         10 * time.Second,
	SchedulerBufferSize: 100,
}

const testWorkflow = `
name: test-workflow
tasks:
  - id: step1
    script: "uptime"
  - id: step2
    script: "uptime"
    depends_on: [step1]
`

func TestEngine_SubmitAndComplete(t *testing.T) {
	logger := slog.Default()
	eng := New(testCfg, logger)

	id, err := eng.SubmitWorkflow(context.Background(), []byte(strings.ReplaceAll(testWorkflow, "\t", "  ")))
	if err != nil {
		t.Fatalf("SubmitWorkflow() error: %v", err)
	}
	if !strings.HasPrefix(id, "wf-") {
		t.Fatalf("unexpected workflow ID format: %s", id)
	}

	// Poll until completed (with timeout).
	deadline := time.After(5 * time.Second)
	for {
		snap, err := eng.GetStatus(id)
		if err != nil {
			t.Fatalf("GetStatus() error: %v", err)
		}
		if snap.Status == types.WorkflowCompleted {
			if len(snap.Results) != 2 {
				t.Fatalf("expected 2 results, got %d", len(snap.Results))
			}
			return
		}
		if snap.Status == types.WorkflowFailed {
			t.Fatalf("workflow failed: %s", snap.Error)
		}
		select {
		case <-deadline:
			t.Fatalf("timed out waiting for workflow completion, status: %s", snap.Status)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func TestEngine_Subscribe(t *testing.T) {
	logger := slog.Default()
	eng := New(testCfg, logger)

	id, err := eng.SubmitWorkflow(context.Background(), []byte(strings.ReplaceAll(testWorkflow, "\t", "  ")))
	if err != nil {
		t.Fatalf("SubmitWorkflow() error: %v", err)
	}

	ch, cancel, err := eng.Subscribe(id)
	if err != nil {
		t.Fatalf("Subscribe() error: %v", err)
	}
	defer cancel()

	// Collect events until the channel closes.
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

	if len(events) == 0 {
		t.Fatal("expected at least 1 execution event via subscription")
	}
}

func TestEngine_GetStatus_NotFound(t *testing.T) {
	logger := slog.Default()
	eng := New(testCfg, logger)

	_, err := eng.GetStatus("nonexistent")
	if err == nil {
		t.Fatal("expected error for nonexistent workflow")
	}
}

func TestEngine_InvalidYAML(t *testing.T) {
	logger := slog.Default()
	eng := New(testCfg, logger)

	_, err := eng.SubmitWorkflow(context.Background(), []byte("not valid workflow"))
	if err == nil {
		t.Fatal("expected error for invalid workflow YAML")
	}
}
