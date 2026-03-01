package agent

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"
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

// --- Tool selection tests ---

// shellTool simulates the shell tool for selection tests.
type shellTool struct{}

func (shellTool) Name() string        { return "shell" }
func (shellTool) Description() string { return "Shell executor" }
func (shellTool) Execute(_ context.Context, input json.RawMessage) (json.RawMessage, error) {
	return input, nil
}

// metricsTool simulates the metrics tool for selection tests.
type metricsTool struct{}

func (metricsTool) Name() string        { return "metrics" }
func (metricsTool) Description() string { return "Metrics reader" }
func (metricsTool) Execute(_ context.Context, input json.RawMessage) (json.RawMessage, error) {
	return input, nil
}

// logTool simulates the log_analyzer tool for selection tests.
type logTool struct{}

func (logTool) Name() string        { return "log_analyzer" }
func (logTool) Description() string { return "Log analyzer" }
func (logTool) Execute(_ context.Context, input json.RawMessage) (json.RawMessage, error) {
	return input, nil
}

func TestSelectTool_KeywordMatching(t *testing.T) {
	reg := newTestRegistry(shellTool{}, metricsTool{}, logTool{})
	logger := slog.Default()
	a := New("selector", reg, logger, 5)

	allowed := []string{"shell", "metrics", "log_analyzer"}

	tests := []struct {
		prompt string
		want   string
	}{
		{"check disk space", "shell"},
		{"run df -h command", "shell"},
		{"show cpu usage", "metrics"},
		{"check system memory", "metrics"},
		{"analyze error logs", "log_analyzer"},
		{"search for errors in log", "log_analyzer"},
		{"check system load average", "metrics"},
	}

	for _, tt := range tests {
		got := a.selectTool(allowed, tt.prompt)
		if got != tt.want {
			t.Errorf("selectTool(%q) = %q, want %q", tt.prompt, got, tt.want)
		}
	}
}

func TestSelectTool_FallbackToFirst(t *testing.T) {
	reg := newTestRegistry(echoTool{})
	logger := slog.Default()
	a := New("fallback", reg, logger, 5)

	// "echo" is not in toolKeywords, so fallback to first available.
	got := a.selectTool([]string{"echo"}, "some unknown prompt")
	if got != "echo" {
		t.Errorf("selectTool fallback = %q, want 'echo'", got)
	}
}

func TestBuildToolInput_Shell(t *testing.T) {
	logger := slog.Default()
	a := New("build-input", nil, logger, 5)

	raw := a.buildToolInput("shell", "check disk space")
	var m map[string]string
	json.Unmarshal(raw, &m)

	if m["command"] != "df -h" {
		t.Errorf("shell input command = %q, want 'df -h'", m["command"])
	}
}

func TestBuildToolInput_Metrics(t *testing.T) {
	logger := slog.Default()
	a := New("build-input", nil, logger, 5)

	raw := a.buildToolInput("metrics", "check cpu usage")
	var m map[string]string
	json.Unmarshal(raw, &m)

	if m["metric"] != "cpu" {
		t.Errorf("metrics input metric = %q, want 'cpu'", m["metric"])
	}
}

func TestBuildToolInput_LogAnalyzer(t *testing.T) {
	logger := slog.Default()
	a := New("build-input", nil, logger, 5)

	raw := a.buildToolInput("log_analyzer", "search for errors")
	var m map[string]interface{}
	json.Unmarshal(raw, &m)

	if m["pattern"] != "(?i)error" {
		t.Errorf("log_analyzer pattern = %q, want '(?i)error'", m["pattern"])
	}
}

func TestExtractCommand(t *testing.T) {
	tests := []struct {
		prompt string
		want   string
	}{
		{"check disk space on server", "df -h"},
		{"show memory usage", "free -h"},
		{"check uptime", "uptime"},
		{"list running processes", "ps aux"},
		{"something unknown", "uptime"},
	}

	for _, tt := range tests {
		got := extractCommand(strings.ToLower(tt.prompt))
		if got != tt.want {
			t.Errorf("extractCommand(%q) = %q, want %q", tt.prompt, got, tt.want)
		}
	}
}
