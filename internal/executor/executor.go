// Package executor 提供确定性的任务执行能力。
//
// 执行器不会做启发式选择，而是根据明确的任务类型进行路由，
// 并将结构化的任务负载转发给已注册的对应工具。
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

// Executor 是调度器和引擎依赖的最小执行接口。
// 该接口便于在测试中做 Mock，也便于后续替换具体实现。
type Executor interface {
	Execute(ctx context.Context, task orchestrator.TaskDef, events chan<- types.ExecutionEvent) types.TaskResult
}

// TaskExecutor 负责以确定性方式执行单个任务。
//
// 它通过注册表将 task.Type 映射到具体工具实现，
// 并把任务负载序列化为工具所需的 JSON 输入。
type TaskExecutor struct {
	id       string
	registry *tools.Registry
	logger   *slog.Logger

	breaker         *circuitbreaker.Breaker
	onCircuitReject func(taskID string, taskType orchestrator.TaskType)
}

// New 创建并返回一个绑定指定执行器 ID 的 TaskExecutor。
// 在本项目中通常将 id 设置为 task.ID，以便日志与链路追踪更直观。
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

// SetCircuitBreaker 为执行器挂载熔断器；传入 nil 表示关闭熔断保护。
func (e *TaskExecutor) SetCircuitBreaker(cb *circuitbreaker.Breaker) {
	e.breaker = cb
}

// OnCircuitReject 设置回调：当熔断器处于打开状态导致请求被拒绝时触发。
func (e *TaskExecutor) OnCircuitReject(fn func(taskID string, taskType orchestrator.TaskType)) {
	e.onCircuitReject = fn
}

// Execute 执行一个任务。
// 调用方应通过 ctx 注入任务级超时与取消信号。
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
		// 事件消费者过慢时丢弃事件，避免阻塞主执行流程，优先保证系统活性。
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
