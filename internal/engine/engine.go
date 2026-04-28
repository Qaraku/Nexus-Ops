// Package engine 负责将 orchestrator、task executor 与 tool registry 组装为统一协调组件。
// 它管理多个并发工作流的生命周期，并将状态持久化委托给 repository.Store，
// 而不是依赖内存中的工作流映射。
package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"time"

	"github.com/nexus-ops/nexus-ops/internal/circuitbreaker"
	"github.com/nexus-ops/nexus-ops/internal/config"
	"github.com/nexus-ops/nexus-ops/internal/executor"
	"github.com/nexus-ops/nexus-ops/internal/observability"
	"github.com/nexus-ops/nexus-ops/internal/orchestrator"
	"github.com/nexus-ops/nexus-ops/internal/repository"
	repoinmemory "github.com/nexus-ops/nexus-ops/internal/repository/inmemory"
	"github.com/nexus-ops/nexus-ops/internal/tools"
	"github.com/nexus-ops/nexus-ops/pkg/types"
)

var errStateStoreNotConfigured = errors.New("engine: repository store is not configured")

// WorkflowState 表示工作流执行状态的快照视图。
type WorkflowState struct {
	ID      string
	Status  types.WorkflowStatus
	Results []types.TaskResult
	Error   string
}

// Engine 是系统顶层协调器，负责工作流提交、事件分发与生命周期状态持久化。
type Engine struct {
	scheduler       *orchestrator.Scheduler
	registry        *tools.Registry
	stateStore      repository.Store
	metrics         *observability.EngineMetrics
	breaker         *circuitbreaker.Breaker // 可选熔断器，用于工具执行保护。
	onCircuitReject func()                  // 熔断器打开导致执行被拒绝时触发。
	logger          *slog.Logger
	cfg             config.OrchestratorConfig
	subscribers     *subscriberHub
}

// New 创建 Engine，并注入默认的内存版 repository 存储实现。
// 生产环境请优先使用 NewWithStore 注入 MySQL 实现。
func New(cfg config.OrchestratorConfig, registry *tools.Registry, logger *slog.Logger) *Engine {
	return NewWithStore(cfg, registry, logger, repoinmemory.New())
}

// NewWithStore 使用显式注入的 repository 存储创建 Engine。
func NewWithStore(cfg config.OrchestratorConfig, registry *tools.Registry, logger *slog.Logger, stateStore repository.Store) *Engine {
	if logger == nil {
		logger = slog.Default()
	}

	e := &Engine{
		registry:    registry,
		stateStore:  stateStore,
		logger:      logger,
		cfg:         cfg,
		subscribers: newSubscriberHub(),
	}

	// 构建调度器按任务调用的执行函数。
	// 每个任务创建独立执行器实例，避免共享可变执行状态。
	execFn := func(ctx context.Context, task orchestrator.TaskDef, events chan<- types.ExecutionEvent) types.TaskResult {
		x := executor.New(task.ID, registry, logger)
		if e.breaker != nil {
			x.SetCircuitBreaker(e.breaker)
		}
		if e.onCircuitReject != nil {
			x.OnCircuitReject(func(_ string, _ orchestrator.TaskType) {
				e.onCircuitReject()
			})
		}
		return x.Execute(ctx, task, events)
	}

	e.scheduler = orchestrator.NewScheduler(
		cfg.MaxConcurrentTasks,
		cfg.WorkflowTimeout,
		cfg.TaskTimeout,
		execFn,
		logger,
	)

	return e
}

// SetCircuitBreaker 为 Engine 设置熔断器。
// 该熔断器会传递给后续创建的所有任务执行器，需在提交工作流前调用。
func (e *Engine) SetCircuitBreaker(cb *circuitbreaker.Breaker) {
	e.breaker = cb
}

// OnCircuitReject 设置回调：每次工具执行因熔断器打开被拒绝时触发。
func (e *Engine) OnCircuitReject(fn func()) {
	e.onCircuitReject = fn
}

// SetMetrics 为 Engine 注入可观测性指标。
// 传入 nil 表示禁用指标采集，不影响执行主流程。
func (e *Engine) SetMetrics(metrics *observability.EngineMetrics) {
	e.metrics = metrics
}

// SubmitWorkflow 解析工作流 YAML，持久化初始工作流/任务记录，
// 并异步启动执行。返回生成的工作流 ID。
func (e *Engine) SubmitWorkflow(ctx context.Context, yamlData []byte) (string, error) {
	if e.stateStore == nil {
		return "", errStateStoreNotConfigured
	}

	dag, err := orchestrator.ParseWorkflow(yamlData)
	if err != nil {
		return "", fmt.Errorf("engine: %w", err)
	}

	id := fmt.Sprintf("wf-%d", time.Now().UnixNano())
	now := time.Now().UTC()

	// 在一个事务里完成工作流主记录与任务快照初始化，避免出现半写入状态。
	err = e.stateStore.RunInTx(ctx, func(txCtx context.Context, tx repository.TxStore) error {
		if err := tx.SaveWorkflow(txCtx, repository.Workflow{
			WorkflowID:  id,
			Status:      types.WorkflowPending,
			Version:     1,
			SubmittedAt: now,
			CreatedAt:   now,
			UpdatedAt:   now,
		}); err != nil {
			return err
		}

		tasks := make([]orchestrator.TaskDef, 0, len(dag.Nodes))
		for _, node := range dag.Nodes {
			tasks = append(tasks, node.Task)
		}
		sort.Slice(tasks, func(i, j int) bool { return tasks[i].ID < tasks[j].ID })

		for _, task := range tasks {
			if err := tx.UpsertTask(txCtx, repository.WorkflowTask{
				WorkflowID:  id,
				TaskID:      task.ID,
				Status:      types.TaskIdle,
				CurrentStep: "queued",
				Version:     1,
				CreatedAt:   now,
				UpdatedAt:   now,
			}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return "", fmt.Errorf("engine: persist initial workflow state: %w", err)
	}

	if e.metrics != nil {
		e.metrics.WorkflowsSubmitted.Inc()
		e.metrics.ActiveWorkflows.Inc()
	}

	e.subscribers.openWorkflow(id)
	e.logger.Info("workflow submitted", "workflow_id", id)

	// 在后台 goroutine 启动工作流执行。
	// 使用 context.Background() 让工作流生命周期独立于调用方 RPC 上下文。
	go e.runWorkflow(context.Background(), id, dag)

	return id, nil
}

// GetWorkflowSnapshot 返回最新持久化的工作流及任务快照。
func (e *Engine) GetWorkflowSnapshot(ctx context.Context, workflowID string) (repository.WorkflowSnapshot, error) {
	if e.stateStore == nil {
		return repository.WorkflowSnapshot{}, errStateStoreNotConfigured
	}
	if workflowID == "" {
		return repository.WorkflowSnapshot{}, errors.New("engine: workflow id is required")
	}

	snapshot, err := e.stateStore.GetWorkflowSnapshot(ctx, workflowID)
	if err != nil {
		return repository.WorkflowSnapshot{}, fmt.Errorf("engine: get workflow snapshot %q: %w", workflowID, err)
	}
	return snapshot, nil
}

// ListWorkflows 返回最近的工作流列表（按提交时间倒序）。
func (e *Engine) ListWorkflows(ctx context.Context, limit int) ([]repository.Workflow, error) {
	if e.stateStore == nil {
		return nil, errStateStoreNotConfigured
	}
	if limit <= 0 {
		limit = 20
	}

	workflows, err := e.stateStore.ListWorkflows(ctx, limit)
	if err != nil {
		return nil, fmt.Errorf("engine: list workflows: %w", err)
	}
	return workflows, nil
}

// GetStatus 基于持久化快照组装并返回工作流状态视图。
func (e *Engine) GetStatus(workflowID string) (WorkflowState, error) {
	snapshot, err := e.GetWorkflowSnapshot(context.Background(), workflowID)
	if err != nil {
		return WorkflowState{}, err
	}

	results := make([]types.TaskResult, 0, len(snapshot.Tasks))
	for _, task := range snapshot.Tasks {
		results = append(results, taskSnapshotToResult(task))
	}

	return WorkflowState{
		ID:      snapshot.Workflow.WorkflowID,
		Status:  snapshot.Workflow.Status,
		Results: results,
		Error:   snapshot.Workflow.Error,
	}, nil
}

// Subscribe 为指定工作流创建并返回事件订阅通道。
// 若工作流已处于终态，则返回一个已关闭通道。
func (e *Engine) Subscribe(workflowID string) (<-chan types.ExecutionEvent, func(), error) {
	if e.stateStore == nil {
		return nil, nil, errStateStoreNotConfigured
	}

	workflow, err := e.stateStore.GetWorkflow(context.Background(), workflowID)
	if err != nil {
		return nil, nil, fmt.Errorf("engine: subscribe workflow %q: %w", workflowID, err)
	}

	ch := make(chan types.ExecutionEvent, 64)
	if isTerminalWorkflowStatus(workflow.Status) {
		close(ch)
		return ch, func() {}, nil
	}

	e.subscribers.add(workflowID, ch)
	cancel := func() {
		e.subscribers.remove(workflowID, ch)
	}
	return ch, cancel, nil
}

// runWorkflow 驱动工作流执行到完成，并持久化所有状态迁移。
func (e *Engine) runWorkflow(ctx context.Context, workflowID string, dag *orchestrator.DAG) {
	defer e.subscribers.closeWorkflow(workflowID)
	runStart := time.Now()
	defer func() {
		if e.metrics == nil {
			return
		}
		e.metrics.ActiveWorkflows.Add(-1)
		e.metrics.WorkflowDuration.ObserveDuration(runStart)
	}()

	taskTypeByID := make(map[string]string, len(dag.Nodes))
	for _, node := range dag.Nodes {
		taskTypeByID[node.Task.ID] = string(node.Task.Type)
	}

	if err := e.transitionWorkflowStatusWithRetry(workflowID, types.WorkflowRunning, ""); err != nil {
		e.logger.Error("failed to persist workflow running state", "workflow_id", workflowID, "error", err)
	}

	// 内部事件通道：调度器写入事件，Engine 负责扇出给订阅者并持久化。
	events := make(chan types.ExecutionEvent, e.cfg.SchedulerBufferSize)
	fanoutDone := make(chan struct{})

	go func() {
		defer close(fanoutDone)
		for ev := range events {
			e.subscribers.broadcast(workflowID, ev)
			if err := e.persistExecutionEvent(workflowID, ev); err != nil {
				e.logger.Error("failed to persist execution event", "workflow_id", workflowID, "task_id", ev.TaskID, "step", ev.Step, "error", err)
			}
		}
	}()

	results, runErr := e.scheduler.Run(ctx, dag, events)
	// 先关闭 events，再等待 fanout 协程退出，确保事件全部广播并写盘完成。
	close(events)
	<-fanoutDone

	for _, result := range results {
		if err := e.persistTaskResult(workflowID, result); err != nil {
			e.logger.Error("failed to persist task result", "workflow_id", workflowID, "task_id", result.TaskID, "error", err)
		}

		if e.metrics != nil {
			status := "error"
			if result.Success {
				status = "success"
			}
			e.metrics.TasksExecuted.Inc("status", status)
			e.metrics.TaskDuration.Observe(result.Duration.Seconds(), "status", status)

			toolName := taskTypeByID[result.TaskID]
			if toolName == "" {
				toolName = "unknown"
			}
			toolResult := "error"
			if result.Success {
				toolResult = "ok"
			}
			e.metrics.ToolInvocations.Inc("tool", toolName, "result", toolResult)
			e.metrics.ToolDuration.Observe(result.Duration.Seconds(), "tool", toolName)
		}
	}

	if runErr != nil {
		if e.metrics != nil {
			e.metrics.WorkflowsCompleted.Inc("status", string(types.WorkflowFailed))
		}
		e.logger.Error("workflow failed", "workflow_id", workflowID, "error", runErr)
		if err := e.transitionWorkflowStatusWithRetry(workflowID, types.WorkflowFailed, runErr.Error()); err != nil {
			e.logger.Error("failed to persist workflow failed state", "workflow_id", workflowID, "error", err)
		}
		return
	}

	if e.metrics != nil {
		e.metrics.WorkflowsCompleted.Inc("status", string(types.WorkflowCompleted))
	}
	if err := e.transitionWorkflowStatusWithRetry(workflowID, types.WorkflowCompleted, ""); err != nil {
		e.logger.Error("failed to persist workflow completed state", "workflow_id", workflowID, "error", err)
		return
	}
	e.logger.Info("workflow completed", "workflow_id", workflowID, "tasks", len(results))
}

func (e *Engine) transitionWorkflowStatusWithRetry(workflowID string, to types.WorkflowStatus, errMsg string) error {
	if e.stateStore == nil {
		return errStateStoreNotConfigured
	}

	const maxRetries = 3
	// 基于版本号做乐观锁重试，解决并发状态更新冲突。
	for i := 0; i < maxRetries; i++ {
		current, err := e.stateStore.GetWorkflow(context.Background(), workflowID)
		if err != nil {
			return err
		}
		if current.Status == to {
			return nil
		}

		now := time.Now().UTC()
		transition := repository.WorkflowStatusTransition{
			WorkflowID:      workflowID,
			ExpectedVersion: current.Version,
			ToStatus:        to,
			Error:           errMsg,
			UpdatedAt:       now,
		}

		// 仅在首次进入 RUNNING 时写 started_at，避免并发重试污染时间语义。
		if to == types.WorkflowRunning && current.StartedAt == nil {
			transition.StartedAt = &now
		}
		if isTerminalWorkflowStatus(to) {
			transition.FinishedAt = &now
		}

		if _, err := e.stateStore.TransitionWorkflowStatus(context.Background(), transition); err != nil {
			if errors.Is(err, repository.ErrVersionConflict) {
				continue
			}
			return err
		}
		return nil
	}

	return repository.ErrVersionConflict
}

func (e *Engine) persistExecutionEvent(workflowID string, ev types.ExecutionEvent) error {
	if e.stateStore == nil {
		return errStateStoreNotConfigured
	}
	if ev.TaskID == "" {
		return nil
	}

	eventAt := ev.Timestamp.UTC()
	if eventAt.IsZero() {
		eventAt = time.Now().UTC()
	}

	if err := e.stateStore.AppendTaskLog(context.Background(), repository.TaskLog{
		WorkflowID: workflowID,
		TaskID:     ev.TaskID,
		Step:       ev.Step,
		Content:    ev.Content,
		ToolCall:   ev.ToolCall,
		OccurredAt: eventAt,
		CreatedAt:  eventAt,
	}); err != nil {
		return err
	}

	taskStatus := types.TaskRunning
	errText := ""
	var startedAt *time.Time
	var finishedAt *time.Time

	// 将事件步骤映射为任务状态与时间戳，保持任务快照与事件日志一致。
	switch ev.Step {
	case "start":
		ts := eventAt
		startedAt = &ts
		taskStatus = types.TaskRunning
	case "tool":
		taskStatus = types.TaskRunning
	case "finish":
		ts := eventAt
		finishedAt = &ts
		taskStatus = types.TaskFinished
	case "error":
		ts := eventAt
		finishedAt = &ts
		taskStatus = types.TaskErrored
		errText = ev.Content
	default:
		taskStatus = types.TaskRunning
	}

	return e.stateStore.UpsertTask(context.Background(), repository.WorkflowTask{
		WorkflowID:  workflowID,
		TaskID:      ev.TaskID,
		Status:      taskStatus,
		CurrentStep: ev.Step,
		Error:       errText,
		StartedAt:   startedAt,
		FinishedAt:  finishedAt,
		UpdatedAt:   eventAt,
		CreatedAt:   eventAt,
	})
}

func (e *Engine) persistTaskResult(workflowID string, result types.TaskResult) error {
	if e.stateStore == nil {
		return errStateStoreNotConfigured
	}
	if result.TaskID == "" {
		return nil
	}

	now := time.Now().UTC()
	status := types.TaskFinished
	step := "finish"
	if !result.Success {
		status = types.TaskErrored
		step = "error"
	}

	// 任务结果回写是事件持久化后的最终兜底，补齐输出与最终错误信息。
	return e.stateStore.UpsertTask(context.Background(), repository.WorkflowTask{
		WorkflowID:  workflowID,
		TaskID:      result.TaskID,
		Status:      status,
		CurrentStep: step,
		Output:      result.Output,
		Error:       result.Error,
		FinishedAt:  &now,
		UpdatedAt:   now,
		CreatedAt:   now,
	})
}

func isTerminalWorkflowStatus(status types.WorkflowStatus) bool {
	return status == types.WorkflowCompleted || status == types.WorkflowFailed || status == types.WorkflowCancelled
}

// taskSnapshotToResult 将任务快照转换为对外返回的 TaskResult 视图。
func taskSnapshotToResult(task repository.WorkflowTask) types.TaskResult {
	result := types.TaskResult{
		ExecutorID: task.TaskID,
		TaskID:     task.TaskID,
		Output:     task.Output,
		Error:      task.Error,
	}
	switch task.Status {
	case types.TaskFinished:
		result.Success = true
	case types.TaskErrored:
		result.Success = false
	default:
		result.Success = false
	}
	return result
}
