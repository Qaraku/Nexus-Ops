// Package agent defines the agent runtime. Each agent is a self-contained
// reasoning loop (observe → think → act → reflect) that runs as an
// independent goroutine. Agents communicate with the orchestrator via
// channels and access DevOps tools through the tool registry.
package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/nexus-ops/nexus-ops/internal/tools"
	"github.com/nexus-ops/nexus-ops/pkg/types"
)

// Agent is a self-contained reasoning unit that executes a task by
// cycling through an observe → think → act → reflect loop. Each
// agent runs as an independent goroutine with its own context.
type Agent struct {
	id       string
	registry *tools.Registry
	logger   *slog.Logger
	maxIter  int // Maximum reasoning iterations before forced termination.
}

// New creates an Agent with the given ID, tool registry, and logger.
// maxIter caps the reasoning loop to prevent infinite cycles.
func New(id string, registry *tools.Registry, logger *slog.Logger, maxIter int) *Agent {
	if maxIter <= 0 {
		maxIter = 10
	}
	return &Agent{
		id:       id,
		registry: registry,
		logger:   logger.With("agent", id),
		maxIter:  maxIter,
	}
}

// Run executes the agent's reasoning loop for the given task prompt
// and allowed tool set. Reasoning events are emitted on the events
// channel at each sub-step. The function blocks until the task is
// complete, the context is cancelled, or maxIter is reached.
func (a *Agent) Run(ctx context.Context, prompt string, allowedTools []string, events chan<- types.ReasoningEvent) types.TaskResult {
	start := time.Now()

	a.emit(events, "observe", fmt.Sprintf("Received task: %s", prompt), "")

	for i := 0; i < a.maxIter; i++ {
		// Check for cancellation at the top of each iteration.
		if err := ctx.Err(); err != nil {
			return a.result(start, false, "", err.Error())
		}

		// --- THINK ---
		// In a real system this would call an LLM. For now, we select
		// the first available tool as a deterministic placeholder.
		toolName := a.selectTool(allowedTools)
		a.emit(events, "think", fmt.Sprintf("Iteration %d: selecting tool %q", i+1, toolName), "")

		if toolName == "" {
			a.emit(events, "reflect", "No tools available, completing with observation only", "")
			return a.result(start, true, "completed (no tools)", "")
		}

		// --- ACT ---
		a.emit(events, "act", fmt.Sprintf("Invoking tool %q", toolName), toolName)

		tool := a.registry.Get(toolName)
		if tool == nil {
			a.emit(events, "reflect", fmt.Sprintf("Tool %q not found in registry", toolName), "")
			return a.result(start, false, "", fmt.Sprintf("tool %q not found", toolName))
		}

		input, _ := json.Marshal(map[string]string{"prompt": prompt})
		output, err := tool.Execute(ctx, input)
		if err != nil {
			a.emit(events, "reflect", fmt.Sprintf("Tool %q returned error: %v", toolName, err), "")
			// Tool errors are not necessarily fatal; the agent may retry
			// with a different approach on the next iteration.
			continue
		}

		// --- REFLECT ---
		a.emit(events, "reflect", fmt.Sprintf("Tool %q returned: %s", toolName, string(output)), "")

		// For this phase, one successful tool call completes the task.
		// Future iterations will add LLM-driven "should I continue?" logic.
		return a.result(start, true, string(output), "")
	}

	// Exhausted all iterations without a definitive result.
	a.emit(events, "reflect", "Max iterations reached", "")
	return a.result(start, false, "", "max iterations reached without resolution")
}

// selectTool picks the tool to invoke. In a full implementation this
// would be driven by an LLM's function-calling output. For now, it
// returns the first allowed tool that exists in the registry.
func (a *Agent) selectTool(allowed []string) string {
	for _, name := range allowed {
		if a.registry.Get(name) != nil {
			return name
		}
	}
	return ""
}

// emit sends a ReasoningEvent on the events channel without blocking.
// If the channel is full, the event is dropped (prefer liveness over
// completeness for streaming).
func (a *Agent) emit(events chan<- types.ReasoningEvent, step, content, toolCall string) {
	ev := types.ReasoningEvent{
		AgentID:   a.id,
		Step:      step,
		Content:   content,
		ToolCall:  toolCall,
		Timestamp: time.Now(),
	}

	select {
	case events <- ev:
	default:
		a.logger.Warn("event channel full, dropping event", "step", step)
	}

	a.logger.Debug("reasoning step", "step", step, "content", content)
}

// result constructs a TaskResult with timing information.
func (a *Agent) result(start time.Time, success bool, output, errMsg string) types.TaskResult {
	return types.TaskResult{
		AgentID:  a.id,
		TaskID:   a.id,
		Success:  success,
		Output:   output,
		Error:    errMsg,
		Duration: time.Since(start),
	}
}
