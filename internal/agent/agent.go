// Package agent defines the agent runtime. Each agent is a self-contained
// reasoning loop (observe → think → act → reflect) that runs as an
// independent goroutine. Agents communicate with the orchestrator via
// channels and access DevOps tools through the tool registry.
package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/nexus-ops/nexus-ops/internal/circuitbreaker"
	"github.com/nexus-ops/nexus-ops/internal/memory"
	"github.com/nexus-ops/nexus-ops/internal/tools"
	"github.com/nexus-ops/nexus-ops/pkg/types"
)

// Agent is a self-contained reasoning unit that executes a task by
// cycling through an observe → think → act → reflect loop. Each
// agent runs as an independent goroutine with its own context.
type Agent struct {
	id             string
	registry       *tools.Registry
	logger         *slog.Logger
	maxIter        int                    // Maximum reasoning iterations before forced termination.
	memory         memory.Store           // Optional RAG memory store; nil disables recall/remember.
	breaker        *circuitbreaker.Breaker // Optional circuit breaker for tool execution.
	onCircuitReject func()                // Called when a tool call is rejected by an open breaker.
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

// SetMemory attaches a memory store to the agent, enabling the
// recall (search past tasks) and remember (save results) steps.
// If store is nil, memory features are disabled.
func (a *Agent) SetMemory(store memory.Store) {
	a.memory = store
}

// SetCircuitBreaker attaches a circuit breaker to the agent. When set,
// all tool executions are wrapped by the breaker. If the breaker is
// open, tool calls are short-circuited with an error.
func (a *Agent) SetCircuitBreaker(cb *circuitbreaker.Breaker) {
	a.breaker = cb
}

// OnCircuitReject sets a callback invoked each time a tool execution is
// rejected because the circuit breaker is open.
func (a *Agent) OnCircuitReject(fn func()) {
	a.onCircuitReject = fn
}

// Run executes the agent's reasoning loop for the given task prompt
// and allowed tool set. Reasoning events are emitted on the events
// channel at each sub-step. The function blocks until the task is
// complete, the context is cancelled, or maxIter is reached.
func (a *Agent) Run(ctx context.Context, prompt string, allowedTools []string, events chan<- types.ReasoningEvent) types.TaskResult {
	start := time.Now()

	a.emit(events, "observe", fmt.Sprintf("Received task: %s", prompt), "")

	// --- RECALL ---
	// Search memory for similar past tasks to provide context.
	a.recall(ctx, prompt, events)

	for i := 0; i < a.maxIter; i++ {
		// Check for cancellation at the top of each iteration.
		if err := ctx.Err(); err != nil {
			return a.result(start, false, "", err.Error())
		}

		// --- THINK ---
		// Select the best tool by matching prompt keywords against
		// the allowed tool list. In a full system this would be
		// driven by an LLM's function-calling output.
		toolName := a.selectTool(allowedTools, prompt)
		a.emit(events, "think", fmt.Sprintf("Iteration %d: selecting tool %q for prompt", i+1, toolName), "")

		if toolName == "" {
			a.emit(events, "reflect", "No tools available, completing with observation only", "")
			return a.result(start, true, "completed (no tools)", "")
		}

		// --- ACT ---
		input := a.buildToolInput(toolName, prompt)
		a.emit(events, "act", fmt.Sprintf("Invoking tool %q with input: %s", toolName, string(input)), toolName)

		tool := a.registry.Get(toolName)
		if tool == nil {
			a.emit(events, "reflect", fmt.Sprintf("Tool %q not found in registry", toolName), "")
			return a.result(start, false, "", fmt.Sprintf("tool %q not found", toolName))
		}

		var output json.RawMessage
		var execErr error

		if a.breaker != nil {
			execErr = a.breaker.Execute(func() error {
				var e error
				output, e = tool.Execute(ctx, input)
				return e
			})
		} else {
			output, execErr = tool.Execute(ctx, input)
		}

		if execErr != nil {
			if errors.Is(execErr, circuitbreaker.ErrOpen) {
				a.emit(events, "reflect", fmt.Sprintf("Circuit breaker open for tool %q, skipping", toolName), "")
				if a.onCircuitReject != nil {
					a.onCircuitReject()
				}
			} else {
				a.emit(events, "reflect", fmt.Sprintf("Tool %q returned error: %v", toolName, execErr), "")
			}
			// Tool errors are not necessarily fatal; the agent may retry
			// with a different approach on the next iteration.
			continue
		}

		// --- REFLECT ---
		a.emit(events, "reflect", fmt.Sprintf("Tool %q returned: %s", toolName, string(output)), "")

		// --- REMEMBER ---
		// Save successful result to memory for future recall.
		a.remember(ctx, prompt, toolName, string(output), events)

		// For this phase, one successful tool call completes the task.
		// Future iterations will add LLM-driven "should I continue?" logic.
		return a.result(start, true, string(output), "")
	}

	// Exhausted all iterations without a definitive result.
	a.emit(events, "reflect", "Max iterations reached", "")
	return a.result(start, false, "", "max iterations reached without resolution")
}

// toolKeywords maps tool names to prompt keywords that indicate the
// tool should be selected. Checked in priority order.
var toolKeywords = map[string][]string{
	"shell":        {"run", "exec", "command", "shell", "df", "free", "uptime", "ps", "ls", "du", "check disk", "disk space"},
	"log_analyzer": {"log", "error", "tail", "grep", "search", "pattern", "analyze"},
	"metrics":      {"metric", "cpu", "memory", "disk usage", "load", "system", "health", "status"},
}

// selectTool picks the best tool by matching prompt keywords against
// the allowed tool list. Falls back to the first available tool.
func (a *Agent) selectTool(allowed []string, prompt string) string {
	lower := strings.ToLower(prompt)

	// First pass: keyword matching.
	for _, name := range allowed {
		if a.registry.Get(name) == nil {
			continue
		}
		if keywords, ok := toolKeywords[name]; ok {
			for _, kw := range keywords {
				if strings.Contains(lower, kw) {
					return name
				}
			}
		}
	}

	// Fallback: first allowed tool that exists in the registry.
	for _, name := range allowed {
		if a.registry.Get(name) != nil {
			return name
		}
	}
	return ""
}

// buildToolInput constructs the proper JSON input for a given tool
// based on the task prompt. This is the "reasoning" layer that
// translates natural-language prompts into structured tool calls.
func (a *Agent) buildToolInput(toolName, prompt string) json.RawMessage {
	lower := strings.ToLower(prompt)

	switch toolName {
	case "shell":
		// Extract a command from the prompt, or infer one from keywords.
		cmd := extractCommand(lower)
		data, _ := json.Marshal(map[string]string{"command": cmd})
		return data

	case "log_analyzer":
		// Default to syslog with an ERROR pattern.
		file := "syslog"
		pattern := ""
		if strings.Contains(lower, "error") {
			pattern = "(?i)error"
		} else if strings.Contains(lower, "warn") {
			pattern = "(?i)warn"
		}
		data, _ := json.Marshal(map[string]interface{}{"file": file, "pattern": pattern, "lines": 50})
		return data

	case "metrics":
		metric := "all"
		if strings.Contains(lower, "cpu") {
			metric = "cpu"
		} else if strings.Contains(lower, "memory") || strings.Contains(lower, "ram") {
			metric = "memory"
		} else if strings.Contains(lower, "disk") {
			metric = "disk"
		} else if strings.Contains(lower, "load") {
			metric = "load"
		}
		data, _ := json.Marshal(map[string]string{"metric": metric})
		return data
	}

	// Fallback: pass the prompt as-is.
	data, _ := json.Marshal(map[string]string{"prompt": prompt})
	return data
}

// extractCommand maps common prompt keywords to shell commands.
func extractCommand(prompt string) string {
	cmdMap := []struct {
		keyword string
		cmd     string
	}{
		{"disk space", "df -h"},
		{"disk", "df -h"},
		{"memory", "free -h"},
		{"ram", "free -h"},
		{"uptime", "uptime"},
		{"process", "ps aux"},
		{"load", "uptime"},
		{"who", "uptime"},
	}

	for _, m := range cmdMap {
		if strings.Contains(prompt, m.keyword) {
			return m.cmd
		}
	}

	// Default command.
	return "uptime"
}

// recall searches memory for similar past tasks and emits a "recall" event
// with the results. Skipped if no memory store is configured.
func (a *Agent) recall(ctx context.Context, prompt string, events chan<- types.ReasoningEvent) {
	if a.memory == nil {
		return
	}

	recalled, err := a.memory.Search(ctx, prompt, 3)
	if err != nil {
		a.logger.Warn("memory recall failed", "error", err)
		return
	}
	if len(recalled) == 0 {
		return
	}

	var summary strings.Builder
	for _, r := range recalled {
		fmt.Fprintf(&summary, "  [%.0f%% match] %s\n", r.Score*100, truncate(r.Text, 200))
	}
	a.emit(events, "recall", fmt.Sprintf("Found %d similar past tasks:\n%s", len(recalled), summary.String()), "")
}

// remember saves the current task result to memory for future recall.
// Skipped if no memory store is configured or the save fails (non-fatal).
func (a *Agent) remember(ctx context.Context, prompt, toolName, output string, events chan<- types.ReasoningEvent) {
	if a.memory == nil {
		return
	}

	rec := memory.Record{
		ID:        memory.NewUUID(),
		Text:      fmt.Sprintf("Task: %s | Tool: %s | Result: %s", prompt, toolName, truncate(output, 500)),
		AgentID:   a.id,
		TaskID:    a.id,
		Tool:      toolName,
		CreatedAt: time.Now(),
	}

	if err := a.memory.Save(ctx, rec); err != nil {
		a.logger.Warn("memory save failed", "error", err)
		return
	}

	a.emit(events, "remember", fmt.Sprintf("Saved trace to memory: %s", rec.ID), "")
}

// truncate caps a string at n characters, appending "..." if truncated.
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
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
