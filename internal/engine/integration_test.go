// Package engine_test contains integration tests for the full engine with real tools.
package engine_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/nexus-ops/nexus-ops/internal/config"
	"github.com/nexus-ops/nexus-ops/internal/engine"
	"github.com/nexus-ops/nexus-ops/internal/tools"
	"github.com/nexus-ops/nexus-ops/internal/tools/loganalyzer"
	"github.com/nexus-ops/nexus-ops/internal/tools/metrics"
	"github.com/nexus-ops/nexus-ops/internal/tools/shell"
	"github.com/nexus-ops/nexus-ops/pkg/types"
)

// TestIntegration_RealTools submits a workflow that uses the real shell,
// log_analyzer, and metrics tools and verifies that actual system data
// flows through the agent reasoning loop end-to-end.
func TestIntegration_RealTools(t *testing.T) {
	// Set up a temp log file for the log analyzer.
	logDir := t.TempDir()
	logContent := "INFO server started\nERROR connection refused from 10.0.0.5\nINFO heartbeat ok\nERROR disk I/O timeout\n"
	if err := os.WriteFile(filepath.Join(logDir, "syslog"), []byte(logContent), 0o644); err != nil {
		t.Fatal(err)
	}

	// Build registry with all three real tools.
	reg := tools.NewRegistry()
	reg.Register(shell.New([]string{"df", "free", "uptime", "echo", "ls"}, 10*time.Second))
	reg.Register(loganalyzer.New(logDir, 100))
	reg.Register(metrics.New())

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	cfg := config.OrchestratorConfig{
		MaxConcurrentAgents: 5,
		WorkflowTimeout:     30 * time.Second,
		SchedulerBufferSize: 200, // Large enough for all concurrent events.
	}

	eng := engine.New(cfg, reg, logger)

	workflow := `
name: integration-health-check
tasks:
  - id: check-disk
    agent: sre-disk
    prompt: "Check disk space usage"
    tools: [shell]
  - id: read-metrics
    agent: sre-metrics
    prompt: "Check cpu and system load"
    tools: [metrics]
  - id: scan-logs
    agent: sre-logs
    prompt: "Search for errors in log files"
    tools: [log_analyzer]
`

	id, err := eng.SubmitWorkflow(context.Background(), []byte(workflow))
	if err != nil {
		t.Fatalf("SubmitWorkflow: %v", err)
	}

	// Subscribe to events.
	ch, cancel, err := eng.Subscribe(id)
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer cancel()

	var events []types.ReasoningEvent
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for ev := range ch {
			events = append(events, ev)
		}
	}()
	wg.Wait()

	// Verify workflow completed.
	state, err := eng.GetStatus(id)
	if err != nil {
		t.Fatalf("GetStatus: %v", err)
	}
	if state.Status != types.WorkflowCompleted {
		t.Fatalf("expected COMPLETED, got %s (error: %s)", state.Status, state.Error)
	}
	if len(state.Results) != 3 {
		t.Fatalf("expected 3 results, got %d", len(state.Results))
	}

	// Verify each task produced real output.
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

		switch r.TaskID {
		case "check-disk":
			// Shell output should be valid JSON with stdout from "df -h".
			var shellOut map[string]interface{}
			if err := json.Unmarshal([]byte(r.Output), &shellOut); err != nil {
				t.Errorf("check-disk: expected JSON output: %v", err)
			}
			if stdout, ok := shellOut["stdout"].(string); !ok || stdout == "" {
				t.Error("check-disk: expected non-empty stdout from df -h")
			}

		case "read-metrics":
			// Metrics output should contain CPU or system info.
			var metricsOut map[string]interface{}
			if err := json.Unmarshal([]byte(r.Output), &metricsOut); err != nil {
				t.Errorf("read-metrics: expected JSON output: %v", err)
			}

		case "scan-logs":
			// Log analyzer should find the ERROR lines.
			var logOut map[string]interface{}
			if err := json.Unmarshal([]byte(r.Output), &logOut); err != nil {
				t.Errorf("scan-logs: expected JSON output: %v", err)
			}
			if count, ok := logOut["line_count"].(float64); !ok || count < 1 {
				t.Error("scan-logs: expected at least 1 matched line")
			}
		}
	}

	// Verify we got reasoning events.
	if len(events) < 12 {
		// 3 tasks × 4 events (observe, think, act, reflect) = 12 minimum
		t.Errorf("expected >= 12 events, got %d", len(events))
	}

	// Log some events for manual inspection.
	t.Logf("Total events: %d", len(events))
	for i, ev := range events {
		if i < 15 {
			t.Logf("  [%s] %s: %s (tool: %s)", ev.AgentID, ev.Step, ev.Content[:min(80, len(ev.Content))], ev.ToolCall)
		}
	}
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
