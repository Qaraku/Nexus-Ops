package engine

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nexus-ops/nexus-ops/internal/config"
	"github.com/nexus-ops/nexus-ops/internal/tools"
	"github.com/nexus-ops/nexus-ops/pkg/types"
)

var testCfg = config.OrchestratorConfig{
	MaxConcurrentTasks:  5,
	WorkflowTimeout:     10 * time.Second,
	TaskTimeout:         10 * time.Second,
	SchedulerBufferSize: 100,
}

type stubTool struct{ name string }

func (t stubTool) Name() string        { return t.name }
func (t stubTool) Description() string { return "stub tool" }
func (t stubTool) Execute(_ context.Context, input json.RawMessage) (json.RawMessage, error) {
	// Deterministic echo.
	return input, nil
}

type slowStubTool struct {
	name  string
	delay time.Duration
}

func (t slowStubTool) Name() string        { return t.name }
func (t slowStubTool) Description() string { return "slow stub tool" }
func (t slowStubTool) Execute(ctx context.Context, input json.RawMessage) (json.RawMessage, error) {
	select {
	case <-time.After(t.delay):
		return input, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

const testWorkflow = `
name: test-workflow
tasks:
  - id: step1
		type: shell
		payload:
			command: "uptime"
  - id: step2
		type: shell
		payload:
			command: "uptime"
    depends_on: [step1]
`

func TestEngine_SubmitAndComplete(t *testing.T) {
	reg := tools.NewRegistry()
	reg.Register(stubTool{name: "shell"})
	logger := slog.Default()
	eng := New(testCfg, reg, logger)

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
	reg := tools.NewRegistry()
	// 使用慢速工具避免“提交后立刻完成”导致的订阅时序竞争。
	reg.Register(slowStubTool{name: "shell", delay: 20 * time.Millisecond})
	logger := slog.Default()
	eng := New(testCfg, reg, logger)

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
	reg := tools.NewRegistry()
	logger := slog.Default()
	eng := New(testCfg, reg, logger)

	_, err := eng.GetStatus("nonexistent")
	if err == nil {
		t.Fatal("expected error for nonexistent workflow")
	}
}

func TestEngine_InvalidYAML(t *testing.T) {
	reg := tools.NewRegistry()
	logger := slog.Default()
	eng := New(testCfg, reg, logger)

	_, err := eng.SubmitWorkflow(context.Background(), []byte("not valid workflow"))
	if err == nil {
		t.Fatal("expected error for invalid workflow YAML")
	}
}
