// Package executor implements deterministic task execution.
//
// The executor does not perform any heuristic selection. It routes tasks by
// explicit type and forwards the structured payload to the corresponding
// registered tool.
package executor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/nexus-ops/nexus-ops/internal/circuitbreaker"
	"github.com/nexus-ops/nexus-ops/internal/orchestrator"
	"github.com/nexus-ops/nexus-ops/internal/tools"
	"github.com/nexus-ops/nexus-ops/pkg/types"
)

// Executor is the minimal interface required by the scheduler/engine.
// It enables easy mocking and swapping implementations.
type Executor interface {
	Execute(ctx context.Context, task orchestrator.TaskDef, events chan<- types.ExecutionEvent) types.TaskResult
}

// TaskExecutor executes a single task deterministically.
//
// It maps task.Type -> tool implementation (via registry) and forwards
// the task payload as tool JSON input.
type TaskExecutor struct {
	id       string
	registry *tools.Registry
	logger   *slog.Logger

	breaker         *circuitbreaker.Breaker
	onCircuitReject func(taskID string, taskType orchestrator.TaskType)
}

// New creates a TaskExecutor bound to a specific executor ID.
// In this codebase we typically set id == task.ID for simpler tracing.
func New(id string, registry *tools.Registry, logger *slog.Logger) *TaskExecutor {
	if logger == nil {
		logger = slog.Default()
	}
	return &TaskExecutor{
		id:       id,
		registry: registry,
		logger:   logger.With("executor", id),
	}
}

// SetCircuitBreaker attaches a circuit breaker. If nil, breaker is disabled.
func (e *TaskExecutor) SetCircuitBreaker(cb *circuitbreaker.Breaker) {
	e.breaker = cb
}

// OnCircuitReject sets a callback invoked when execution is rejected because
// the circuit breaker is open.
func (e *TaskExecutor) OnCircuitReject(fn func(taskID string, taskType orchestrator.TaskType)) {
	e.onCircuitReject = fn
}

// Execute runs a single task.
// The caller is responsible for injecting task-level timeouts via ctx.
func (e *TaskExecutor) Execute(ctx context.Context, task orchestrator.TaskDef, events chan<- types.ExecutionEvent) types.TaskResult {
	start := time.Now()

	if err := ctx.Err(); err != nil {
		return e.result(start, task.ID, false, "", err.Error())
	}
	if task.ID == "" {
		return e.result(start, task.ID, false, "", "executor: task id is required")
	}
	if task.Type == "" {
		return e.result(start, task.ID, false, "", "executor: task type is required")
	}
	if e.registry == nil {
		return e.result(start, task.ID, false, "", "executor: tool registry is nil")
	}

	e.emit(events, "start", fmt.Sprintf("task started (type=%s)", task.Type), "")

	switch task.Type {
	case orchestrator.TaskTypeShell, orchestrator.TaskTypeLogAnalyzer, orchestrator.TaskTypeMetrics:
		out, err := e.execTool(ctx, task, string(task.Type), events)
		if err != nil {
			e.emit(events, "error", err.Error(), "")
			return e.result(start, task.ID, false, "", err.Error())
		}
		e.emit(events, "finish", "task finished", "")
		return e.result(start, task.ID, true, out, "")
	default:
		err := fmt.Errorf("executor: unsupported task type %q", task.Type)
		e.emit(events, "error", err.Error(), "")
		return e.result(start, task.ID, false, "", err.Error())
	}
}

func (e *TaskExecutor) execTool(ctx context.Context, task orchestrator.TaskDef, toolName string, events chan<- types.ExecutionEvent) (string, error) {
	tool := e.registry.Get(toolName)
	if tool == nil {
		return "", fmt.Errorf("executor: tool %q is not registered", toolName)
	}

	payload := task.Payload
	if payload == nil {
		payload = map[string]any{}
	}
	input, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("executor: marshal payload: %w", err)
	}

	e.emit(events, "tool", fmt.Sprintf("invoke %s", toolName), toolName)

	var output json.RawMessage
	execFn := func() error {
		var execErr error
		output, execErr = tool.Execute(ctx, input)
		return execErr
	}

	if e.breaker != nil {
		err = e.breaker.Execute(execFn)
	} else {
		err = execFn()
	}
	if err != nil {
		if errors.Is(err, circuitbreaker.ErrOpen) {
			if e.onCircuitReject != nil {
				e.onCircuitReject(task.ID, task.Type)
			}
			return "", fmt.Errorf("executor: circuit breaker open (tool=%s)", toolName)
		}
		return "", fmt.Errorf("executor: tool %q failed: %w", toolName, err)
	}

	return string(output), nil
}

func (e *TaskExecutor) emit(events chan<- types.ExecutionEvent, step, content, toolCall string) {
	if events == nil {
		return
	}
	ev := types.ExecutionEvent{
		TaskID:    e.id,
		Step:      step,
		Content:   content,
		ToolCall:  toolCall,
		Timestamp: time.Now(),
	}
	select {
	case events <- ev:
	default:
		// Drop if slow consumer; prefer liveness.
	}
}

func (e *TaskExecutor) result(start time.Time, taskID string, success bool, output, errMsg string) types.TaskResult {
	return types.TaskResult{
		ExecutorID: e.id,
		TaskID:     taskID,
		Success:    success,
		Output:     output,
		Error:      errMsg,
		Duration:   time.Since(start),
	}
}
