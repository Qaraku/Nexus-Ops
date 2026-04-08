// Package engine ties together the orchestrator, task executor, and tool
// registry into a single coordinating component. It manages the lifecycle
// of multiple concurrent workflows and delegates state persistence to
// repository.Store instead of in-memory workflow maps.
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
	"github.com/nexus-ops/nexus-ops/internal/memory"
	"github.com/nexus-ops/nexus-ops/internal/orchestrator"
	"github.com/nexus-ops/nexus-ops/internal/repository"
	repoinmemory "github.com/nexus-ops/nexus-ops/internal/repository/inmemory"
	"github.com/nexus-ops/nexus-ops/internal/tools"
	"github.com/nexus-ops/nexus-ops/pkg/types"
)

var errStateStoreNotConfigured = errors.New("engine: repository store is not configured")

// WorkflowState holds a persisted snapshot of a workflow execution.
type WorkflowState struct {
	ID      string
	Status  types.WorkflowStatus
	Results []types.TaskResult
	Error   string
}

// Engine is the top-level coordinator that manages workflow submissions,
// routes events to subscribers, and persists workflow lifecycle data.
type Engine struct {
	scheduler       *orchestrator.Scheduler
	registry        *tools.Registry
	stateStore      repository.Store
	memStore        memory.Store            // Optional memory store; nil disables persistence/search.
	breaker         *circuitbreaker.Breaker // Optional circuit breaker for tool execution.
	onCircuitReject func()                  // Called when a task execution is rejected by open breaker.
	logger          *slog.Logger
	cfg             config.OrchestratorConfig
	subscribers     *subscriberHub
}

// New creates an Engine and injects a default in-memory repository store.
// 生产环境请优先使用 NewWithStore 注入 MySQL 实现。
func New(cfg config.OrchestratorConfig, registry *tools.Registry, logger *slog.Logger, memStore ...memory.Store) *Engine {
	return NewWithStore(cfg, registry, logger, repoinmemory.New(), memStore...)
}

// NewWithStore creates an Engine with an explicit repository store injection.
// memStore is optional: pass nil to disable memory persistence/search.
func NewWithStore(cfg config.OrchestratorConfig, registry *tools.Registry, logger *slog.Logger, stateStore repository.Store, memStore ...memory.Store) *Engine {
	var vectorStore memory.Store
	if len(memStore) > 0 {
		vectorStore = memStore[0]
	}

	if logger == nil {
		logger = slog.Default()
	}

	e := &Engine{
		registry:    registry,
		stateStore:  stateStore,
		memStore:    vectorStore,
		logger:      logger,
		cfg:         cfg,
		subscribers: newSubscriberHub(),
	}

	// Build the executor function that the scheduler invokes per task.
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

// SetCircuitBreaker attaches a circuit breaker that will be propagated
// to all task executors created by the engine. Must be called before
// submitting workflows.
func (e *Engine) SetCircuitBreaker(cb *circuitbreaker.Breaker) {
	e.breaker = cb
}

// OnCircuitReject sets a callback invoked each time a tool execution is
// rejected by an open circuit breaker.
func (e *Engine) OnCircuitReject(fn func()) {
	e.onCircuitReject = fn
}

// SubmitWorkflow parses the YAML definition, persists initial workflow/task records,
// and begins asynchronous execution. Returns the generated workflow ID.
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

	e.subscribers.openWorkflow(id)
	e.logger.Info("workflow submitted", "workflow_id", id)

	// Launch workflow execution in a background goroutine.
	// Use context.Background() so the workflow outlives the caller's RPC context.
	go e.runWorkflow(context.Background(), id, dag)

	return id, nil
}

// GetWorkflowSnapshot returns the latest persisted workflow + task snapshot.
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

// GetStatus returns a workflow state view assembled from persisted snapshot data.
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

// Subscribe creates a new event channel for the given workflow and returns it.
// If the workflow is already in terminal state, the channel is returned pre-closed.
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

// runWorkflow drives a workflow to completion and persists all state transitions.
func (e *Engine) runWorkflow(ctx context.Context, workflowID string, dag *orchestrator.DAG) {
	defer e.subscribers.closeWorkflow(workflowID)

	if err := e.transitionWorkflowStatusWithRetry(workflowID, types.WorkflowRunning, ""); err != nil {
		e.logger.Error("failed to persist workflow running state", "workflow_id", workflowID, "error", err)
	}

	// Internal event channel: the scheduler writes here, we fan-out and persist.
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
	close(events)
	<-fanoutDone

	for _, result := range results {
		if err := e.persistTaskResult(workflowID, result); err != nil {
			e.logger.Error("failed to persist task result", "workflow_id", workflowID, "task_id", result.TaskID, "error", err)
		}
	}

	if runErr != nil {
		e.logger.Error("workflow failed", "workflow_id", workflowID, "error", runErr)
		if err := e.transitionWorkflowStatusWithRetry(workflowID, types.WorkflowFailed, runErr.Error()); err != nil {
			e.logger.Error("failed to persist workflow failed state", "workflow_id", workflowID, "error", err)
		}
		return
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
