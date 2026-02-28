package agent

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/nexus-ops/nexus-ops/internal/tools"
	"github.com/nexus-ops/nexus-ops/pkg/types"
)

// echoTool is a test tool that echoes back its input.
type echoTool struct{}

func (echoTool) Name() string        { return "echo" }
func (echoTool) Description() string { return "Echoes input back" }
func (echoTool) Execute(_ context.Context, input json.RawMessage) (json.RawMessage, error) {
	return input, nil
}

// failTool always returns an error.
type failTool struct{}

func (failTool) Name() string        { return "fail" }
func (failTool) Description() string { return "Always fails" }
func (failTool) Execute(_ context.Context, _ json.RawMessage) (json.RawMessage, error) {
	return nil, context.DeadlineExceeded
}

func newTestRegistry(tt ...tools.Tool) *tools.Registry {
	r := tools.NewRegistry()
	for _, t := range tt {
		r.Register(t)
	}
	return r
}

func TestAgent_SuccessfulRun(t *testing.T) {
	reg := newTestRegistry(echoTool{})
	logger := slog.Default()
	a := New("test-agent", reg, logger, 5)

	events := make(chan types.ReasoningEvent, 50)
	var collected []types.ReasoningEvent
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for e := range events {
			collected = append(collected, e)
		}
	}()

	result := a.Run(context.Background(), "check disk usage", []string{"echo"}, events)
	close(events)
	wg.Wait()

	if !result.Success {
		t.Fatalf("expected success, got error: %s", result.Error)
	}
	if result.AgentID != "test-agent" {
		t.Errorf("AgentID = %q, want %q", result.AgentID, "test-agent")
	}
	if result.Duration <= 0 {
		t.Error("Duration should be positive")
	}

	// Should have emitted: observe, think, act, reflect (at minimum).
	if len(collected) < 4 {
		t.Errorf("expected >= 4 events, got %d", len(collected))
	}

	// Verify event step sequence.
	expectedSteps := []string{"observe", "think", "act", "reflect"}
	for i, want := range expectedSteps {
		if i >= len(collected) {
			break
		}
		if collected[i].Step != want {
			t.Errorf("event[%d].Step = %q, want %q", i, collected[i].Step, want)
		}
	}
}

func TestAgent_NoTools(t *testing.T) {
	reg := tools.NewRegistry() // empty registry
	logger := slog.Default()
	a := New("no-tools", reg, logger, 5)

	events := make(chan types.ReasoningEvent, 50)
	result := a.Run(context.Background(), "analyze logs", nil, events)

	if !result.Success {
		t.Fatalf("expected success with no tools, got error: %s", result.Error)
	}
}

func TestAgent_ContextCancellation(t *testing.T) {
	reg := newTestRegistry(echoTool{})
	logger := slog.Default()
	a := New("cancel-test", reg, logger, 100)

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Cancel immediately.

	events := make(chan types.ReasoningEvent, 50)
	result := a.Run(ctx, "will be cancelled", []string{"echo"}, events)

	if result.Success {
		t.Fatal("expected failure due to cancellation")
	}
}

func TestAgent_MaxIterations(t *testing.T) {
	// failTool always errors, so the agent will retry until maxIter.
	reg := newTestRegistry(failTool{})
	logger := slog.Default()
	a := New("iter-test", reg, logger, 3)

	events := make(chan types.ReasoningEvent, 100)
	result := a.Run(context.Background(), "retry me", []string{"fail"}, events)

	if result.Success {
		t.Fatal("expected failure after max iterations")
	}
	if result.Error != "max iterations reached without resolution" {
		t.Errorf("unexpected error: %s", result.Error)
	}
}

func TestAgent_ToolCallAppearsInEvents(t *testing.T) {
	reg := newTestRegistry(echoTool{})
	logger := slog.Default()
	a := New("tool-event", reg, logger, 5)

	events := make(chan types.ReasoningEvent, 50)
	var collected []types.ReasoningEvent
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for e := range events {
			collected = append(collected, e)
		}
	}()

	_ = a.Run(context.Background(), "test", []string{"echo"}, events)
	close(events)
	wg.Wait()

	// Find the "act" event and verify ToolCall is populated.
	found := false
	for _, e := range collected {
		if e.Step == "act" && e.ToolCall == "echo" {
			found = true
			break
		}
	}
	if !found {
		t.Error("expected an 'act' event with ToolCall='echo'")
	}
}

func TestAgent_ConcurrentSafety(t *testing.T) {
	// Run multiple agents concurrently sharing the same registry.
	reg := newTestRegistry(echoTool{})
	logger := slog.Default()

	var wg sync.WaitGroup
	events := make(chan types.ReasoningEvent, 500)

	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			a := New(
				"concurrent-"+time.Now().String(),
				reg, logger, 3,
			)
			a.Run(context.Background(), "concurrent task", []string{"echo"}, events)
		}(i)
	}

	wg.Wait()
	close(events)

	count := 0
	for range events {
		count++
	}
	if count == 0 {
		t.Fatal("expected events from concurrent agents")
	}
}
