// Package engine composes workflow scheduling, task execution, persistence,
// recovery, retries, and event delivery into the runtime coordination layer.
package engine

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nexus-ops/nexus-ops/internal/config"
	"github.com/nexus-ops/nexus-ops/internal/observability"
	"github.com/nexus-ops/nexus-ops/internal/orchestrator"
	"github.com/nexus-ops/nexus-ops/internal/repository"
	repoinmemory "github.com/nexus-ops/nexus-ops/internal/repository/inmemory"
	"github.com/nexus-ops/nexus-ops/pkg/types"
	"gopkg.in/yaml.v3"
)

var (
	errStateStoreNotConfigured = errors.New("engine: repository store is not configured")
	// ErrInvalidWorkflowDefinition identifies submission failures caused by the
	// caller-provided workflow definition or its request-scoped resolution data.
	ErrInvalidWorkflowDefinition = errors.New("engine: invalid workflow definition")
	// ErrShuttingDown reports that Engine no longer accepts new workflows.
	ErrShuttingDown = errors.New("engine: shutting down")
)

const maxWorkflowYAMLBytes = 1 << 20 // 1 MiB hard limit for workflow definitions.

const (
	initialPersistMaxAttempts  = 16
	stateTransitionMaxAttempts = 5
)

// Engine is the top-level runtime coordinator for workflow execution.
type Engine struct {
	// Core runtime components.
	scheduler   *orchestrator.Scheduler
	stateStore  repository.Store
	execution   taskExecution
	lifecycle   engineLifecycle
	attempts    attemptTracker
	subscribers *subscriberHub

	// Runtime policy and shared capacity.
	cfg             config.OrchestratorConfig
	globalTaskSlots *orchestrator.TaskSlotLimiter

	// Infrastructure.
	logger  *slog.Logger
	metrics *observability.EngineMetrics

	// Process identity.
	instanceID     string
	lastWorkflowID atomic.Int64
	lastAttemptID  atomic.Int64

	// Deterministic hooks used by retry/recovery tests.
	now    func() time.Time
	random func() float64
}

// Option configures Engine dependencies and deterministic test hooks.
type Option func(*Engine)

// WithClock overrides the UTC clock used by retry and recovery logic.
func WithClock(now func() time.Time) Option {
	return func(e *Engine) {
		if now != nil {
			e.now = now
		}
	}
}

// WithRetryRandom overrides the [0,1] random source used for retry jitter.
func WithRetryRandom(random func() float64) Option {
	return func(e *Engine) {
		if random != nil {
			e.random = random
		}
	}
}

// WithExecutionConfig injects the host-level task backend policy. Submitted
// task definitions are resolved against it before persistence, so later
// configuration changes cannot alter unfinished workflows during recovery.
func WithExecutionConfig(cfg config.ExecutionConfig) Option {
	return func(e *Engine) {
		e.execution.configure(cfg)
	}
}

// New creates an Engine backed by the in-memory repository.
// Production callers should prefer NewWithStore with a durable Store.
func New(cfg config.OrchestratorConfig, logger *slog.Logger) *Engine {
	return NewWithStore(cfg, logger, repoinmemory.New())
}

// NewWithStore creates an Engine with an explicit repository Store.
func NewWithStore(cfg config.OrchestratorConfig, logger *slog.Logger, stateStore repository.Store, options ...Option) *Engine {
	if logger == nil {
		logger = slog.Default()
	}

	e := &Engine{
		stateStore:  stateStore,
		logger:      logger,
		cfg:         cfg,
		execution:   newTaskExecution(logger),
		subscribers: newSubscriberHub(),
		lifecycle:   newEngineLifecycle(),
		attempts:    newAttemptTracker(),
		instanceID:  newEngineInstanceID(),
		now: func() time.Time {
			return time.Now().UTC()
		},
		random: func() float64 {
			return float64(time.Now().UnixNano()%1000000) / 1000000
		},
	}

	globalTaskSlots, slotErr := orchestrator.NewTaskSlotLimiter(cfg.MaxConcurrentTasks)
	if slotErr != nil {
		// Config.Load rejects this condition. Keep New/NewWithStore defensive for
		// tests and embedders that construct OrchestratorConfig directly.
		globalTaskSlots, _ = orchestrator.NewTaskSlotLimiter(1)
		logger.Error("invalid global task-slot configuration; falling back to one slot", "error", slotErr)
	}
	e.globalTaskSlots = globalTaskSlots
	globalTaskSlots.SetObserver(func(snapshot orchestrator.TaskSlotSnapshot) {
		e.observeTaskSlots(snapshot)
	})
	perWorkflowSlots := cfg.MaxConcurrentTasksPerWorkflow
	if perWorkflowSlots == 0 {
		perWorkflowSlots = cfg.MaxConcurrentTasks
	}
	if perWorkflowSlots <= 0 {
		perWorkflowSlots = 1
	}

	// Each scheduled task gets an independent executor instance so mutable
	// execution state is not shared across attempts.
	execFn := func(ctx context.Context, task orchestrator.TaskDef, execution orchestrator.ExecutionContext, events chan<- types.ExecutionEvent) types.TaskResult {
		return e.execution.execute(ctx, task, execution, events)
	}

	e.scheduler = orchestrator.NewScheduler(
		perWorkflowSlots,
		cfg.WorkflowTimeout,
		cfg.TaskTimeout,
		execFn,
		logger,
	).WithGlobalTaskSlots(globalTaskSlots)
	for _, option := range options {
		if option != nil {
			option(e)
		}
	}
	if err := e.execution.registerBuiltinExecutors(); err != nil {
		startupErr := fmt.Errorf("engine: register executors: %w", err)
		e.lifecycle.markStartupFailed(startupErr)
		logger.Error("engine executor registration failed", "error", err)
		return e
	}

	// Recovery completes synchronously before submissions are accepted. Keep the
	// constructor signature stable and surface recovery failure through startupErr.
	if stateStore != nil {
		if err := e.Recover(context.Background()); err != nil {
			startupErr := fmt.Errorf("engine: recovery scan: %w", err)
			e.lifecycle.markStartupFailed(startupErr)
			logger.Error("engine recovery scan failed", "error", err)
		}
	}

	return e
}

// SubmitWorkflow validates and persists a workflow definition, then starts it asynchronously.
func (e *Engine) SubmitWorkflow(ctx context.Context, yamlData []byte) (string, error) {
	return e.SubmitWorkflowWithBaseDir(ctx, yamlData, "")
}

// SubmitWorkflowWithBaseDir resolves relative Local working directories against
// an explicit, submitter-provided server-visible directory before persistence.
func (e *Engine) SubmitWorkflowWithBaseDir(ctx context.Context, yamlData []byte, baseDir string) (string, error) {
	if e.stateStore == nil {
		return "", errStateStoreNotConfigured
	}

	// Hold the submission gate until the accepted workflow is registered as a run.
	releaseSubmission, err := e.lifecycle.guardSubmission()
	if err != nil {
		return "", err
	}
	defer releaseSubmission()

	if len(yamlData) > maxWorkflowYAMLBytes {
		return "", invalidWorkflowDefinition(fmt.Errorf("workflow YAML exceeds size limit of %d bytes", maxWorkflowYAMLBytes))
	}
	if e.cfg.WorkflowTimeout <= 0 {
		return "", errors.New("engine: workflow timeout must be positive")
	}

	dag, err := orchestrator.ParseWorkflow(yamlData)
	if err != nil {
		return "", invalidWorkflowDefinition(err)
	}
	if err := e.execution.resolve(dag, baseDir); err != nil {
		return "", invalidWorkflowDefinition(err)
	}
	if err := e.validateWorkflowRetryBudget(dag); err != nil {
		return "", invalidWorkflowDefinition(err)
	}

	id := e.nextWorkflowID()
	now := e.nowUTC()
	deadline := now.Add(e.cfg.WorkflowTimeout)

	// No task can start before this transaction commits, so version conflicts are
	// safe to retry here while reusing the same workflow ID.
	err = e.persistInitialWorkflow(ctx, id, yamlData, dag, now, deadline)
	if err != nil {
		return "", fmt.Errorf("engine: persist initial workflow state: %w", err)
	}

	// Persist RUNNING before the scheduler can launch any task. If this gate fails,
	// converge to FAILED and return without executing external work.
	if err := e.transitionWorkflowStatusWithRetry(id, types.WorkflowRunning, ""); err != nil {
		startErr := fmt.Errorf("engine: persist workflow running state: %w", err)
		if failErr := e.transitionWorkflowStatusWithRetry(id, types.WorkflowFailed, startErr.Error()); failErr != nil {
			e.logger.Error("failed to persist workflow start failure", "workflow_id", id, "error", failErr)
		}
		return id, startErr
	}

	workflowCtx, registered := e.lifecycle.registerRun(id)
	if !registered {
		return id, fmt.Errorf("engine: workflow %s could not be registered", id)
	}

	if e.metrics != nil {
		e.metrics.WorkflowsSubmitted.Inc()
		e.metrics.ActiveWorkflows.Inc()
	}

	e.subscribers.openWorkflow(id)
	e.logger.Info("workflow submitted", "workflow_id", id)

	// Before background execution starts, the workflow is queryable as RUNNING
	// and registered with lifecycle shutdown for cancellation and waiting.
	go func() {
		plans := e.runWorkflow(workflowCtx, id, dag, nil)
		e.lifecycle.finishRun(id)
		e.scheduleRetryPlans(plans)
	}()

	return id, nil
}

func invalidWorkflowDefinition(err error) error {
	return fmt.Errorf("%w: %w", ErrInvalidWorkflowDefinition, err)
}

func (e *Engine) validateWorkflowRetryBudget(dag *orchestrator.DAG) error {
	for _, node := range dag.Nodes {
		policy := node.Task.Retry
		if policy != nil && policy.MaxAttempts > 1 && policy.InitialBackoff >= e.cfg.WorkflowTimeout {
			return fmt.Errorf("engine: task %q retry initial_backoff exceeds workflow timeout", node.Task.ID)
		}
	}
	return nil
}

// Shutdown stops accepting workflows, cancels active runs, and waits for them to finish.
// Repeated calls share the same shutdown sequence; ctx bounds the caller's wait.
func (e *Engine) Shutdown(ctx context.Context) error {
	return e.lifecycle.shutdown(ctx)
}

// CancelWorkflow explicitly cancels one workflow and returns its persisted
// status after the operation. Unlike normal Shutdown, it resolves WAITING_RETRY
// tasks instead of preserving them for restart recovery. Repeated cancellation
// of an already-CANCELLED workflow re-enters task reconciliation so a previous
// partial persistence failure can converge.
func (e *Engine) CancelWorkflow(ctx context.Context, workflowID string) (types.WorkflowStatus, error) {
	if e.stateStore == nil {
		return "", errStateStoreNotConfigured
	}
	if ctx == nil {
		ctx = context.Background()
	}
	workflowStatus, err := e.persistWorkflowCancellation(ctx, workflowID)
	if err != nil {
		return "", err
	}
	if workflowStatus != types.WorkflowCancelled {
		return workflowStatus, nil
	}
	e.lifecycle.cancelRun(workflowID)
	if err := e.reconcileCancelledTasks(ctx, workflowID); err != nil {
		return workflowStatus, err
	}
	return workflowStatus, nil
}

func (e *Engine) persistWorkflowCancellation(ctx context.Context, workflowID string) (types.WorkflowStatus, error) {
	for attempt := 0; attempt < stateTransitionMaxAttempts; attempt++ {
		workflow, err := e.stateStore.GetWorkflow(ctx, workflowID)
		if err != nil {
			return "", err
		}
		if isTerminalWorkflowStatus(workflow.Status) {
			return workflow.Status, nil
		}

		now := e.nowUTC()
		if _, err := e.stateStore.TransitionWorkflowStatus(ctx, repository.WorkflowStatusTransition{
			WorkflowID: workflowID, ExpectedVersion: workflow.Version,
			ToStatus: types.WorkflowCancelled, Error: "workflow cancelled by user",
			FinishedAt: &now, UpdatedAt: now,
		}); err == nil {
			return types.WorkflowCancelled, nil
		} else if !errors.Is(err, repository.ErrVersionConflict) {
			return "", err
		}
		time.Sleep(retryBackoff(attempt))
	}
	return "", repository.ErrVersionConflict
}

func (e *Engine) reconcileCancelledTasks(ctx context.Context, workflowID string) error {
	tasks, err := e.stateStore.GetWorkflowTasks(ctx, workflowID)
	if err != nil {
		return err
	}
	for _, task := range tasks {
		if err := e.cancelPendingTaskWithRetry(ctx, task); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) cancelPendingTaskWithRetry(ctx context.Context, task repository.WorkflowTask) error {
	for attempt := 0; attempt < stateTransitionMaxAttempts; attempt++ {
		if task.Status != types.TaskWaitingRetry && task.Status != types.TaskPending {
			return nil
		}
		now := e.nowUTC()
		if _, err := e.stateStore.TransitionTaskStatus(ctx, repository.TaskStatusTransition{
			WorkflowID: task.WorkflowID, TaskID: task.TaskID, ExpectedVersion: task.Version,
			ToStatus: types.TaskCancelled, CurrentStep: "cancelled", Error: "workflow cancelled by user",
			FinishedAt: &now, UpdatedAt: now,
		}); err == nil {
			return nil
		} else if !errors.Is(err, repository.ErrVersionConflict) {
			return err
		}

		current, err := e.getWorkflowTask(ctx, task.WorkflowID, task.TaskID)
		if err != nil {
			return err
		}
		task = current
	}
	return fmt.Errorf("engine: cancel task %q after %d version conflicts: %w", task.TaskID, stateTransitionMaxAttempts, repository.ErrVersionConflict)
}

// runWorkflow drives one executable workflow fragment. WAITING_RETRY keeps the
// workflow active and returns persisted retry plans; terminal runs close subscribers.
func (e *Engine) runWorkflow(ctx context.Context, workflowID string, dag *orchestrator.DAG, deferredPlans []retryPlan) []retryPlan {
	terminal := true
	defer func() {
		if terminal {
			e.subscribers.closeWorkflow(workflowID)
		}
	}()
	runStart := time.Now()
	defer func() {
		if e.metrics == nil || !terminal {
			return
		}
		e.metrics.ActiveWorkflows.Add(-1)
		e.metrics.WorkflowDuration.ObserveDuration(runStart)
	}()

	events := make(chan types.ExecutionEvent, e.cfg.SchedulerBufferSize)
	fanoutDone := make(chan struct{})
	go func() {
		defer close(fanoutDone)
		for ev := range events {
			e.subscribers.broadcast(workflowID, ev)
			if err := e.persistExecutionEvent(workflowID, ev); err != nil {
				e.logger.Error("failed to persist execution event", "workflow_id", workflowID, "task_id", ev.TaskID, "step", ev.Kind, "error", err)
			}
		}
	}()

	workflow, err := e.stateStore.GetWorkflow(context.Background(), workflowID)
	if err != nil {
		close(events)
		<-fanoutDone
		e.flushWorkflowLogRetention(workflowID)
		e.logger.Error("failed to load workflow before scheduling", "workflow_id", workflowID, "error", err)
		return nil
	}
	plans := append([]retryPlan(nil), deferredPlans...)
	var plansMu sync.Mutex
	scheduler := e.scheduler.WithWorkflowID(workflowID).WithBeforeExecute(func(taskCtx context.Context, task orchestrator.TaskDef) error {
		return e.prepareTaskAttempt(taskCtx, workflowID, task.ID)
	}).WithBeforeLaunch(func(taskCtx context.Context, task orchestrator.TaskDef) (orchestrator.ExecutionContext, error) {
		if err := e.startTaskAttempt(taskCtx, workflowID, task.ID); err != nil {
			return orchestrator.ExecutionContext{}, err
		}
		attemptID, ok := e.attempts.activeID(workflowID, task.ID)
		if !ok {
			return orchestrator.ExecutionContext{}, fmt.Errorf("engine: missing active attempt after launch gate for %s/%s", workflowID, task.ID)
		}
		return orchestrator.ExecutionContext{WorkflowID: workflowID, AttemptID: attemptID}, nil
	}).WithAfterExecute(func(taskCtx context.Context, task orchestrator.TaskDef, result types.TaskResult) (orchestrator.TaskResultAction, error) {
		action, plan, persistErr := e.persistTaskResultWithRetry(workflowID, task, result, workflow.DeadlineAt)
		if persistErr != nil {
			return orchestrator.TaskResultFailure, persistErr
		}
		e.attempts.forget(workflowID, result.TaskID)
		if e.metrics != nil {
			status := "error"
			if result.Success {
				status = "success"
			}
			e.metrics.TasksExecuted.Inc("status", status)
			e.metrics.TaskDuration.Observe(result.Duration.Seconds(), "status", status)
		}
		if plan != nil {
			plansMu.Lock()
			plans = append(plans, *plan)
			plansMu.Unlock()
		}
		return action, nil
	})
	if len(deferredPlans) > 0 {
		deferredTaskIDs := make([]string, 0, len(deferredPlans))
		for _, plan := range deferredPlans {
			deferredTaskIDs = append(deferredTaskIDs, plan.taskID)
		}
		scheduler = scheduler.WithDeferredTasks(deferredTaskIDs)
	}
	if workflow.DeadlineAt != nil {
		scheduler = scheduler.WithWorkflowDeadline(*workflow.DeadlineAt, e.nowUTC)
	}
	results, runErr := scheduler.Run(ctx, dag, events)
	close(events)
	<-fanoutDone
	e.flushWorkflowLogRetention(workflowID)

	if errors.Is(runErr, orchestrator.ErrRetryWaiting) {
		terminal = false
		e.logger.Info("workflow waiting for task retry", "workflow_id", workflowID, "tasks", len(plans))
		return plans
	}
	if runErr != nil {
		terminalStatus := types.WorkflowFailed
		if errors.Is(runErr, context.Canceled) || errors.Is(ctx.Err(), context.Canceled) {
			terminalStatus = types.WorkflowCancelled
		}
		if e.metrics != nil {
			e.metrics.WorkflowsCompleted.Inc("status", string(terminalStatus))
		}
		e.logger.Error("workflow ended unsuccessfully", "workflow_id", workflowID, "status", terminalStatus, "error", runErr)
		if err := e.transitionWorkflowStatusWithRetry(workflowID, terminalStatus, runErr.Error()); err != nil {
			e.logger.Error("failed to persist workflow terminal state", "workflow_id", workflowID, "status", terminalStatus, "error", err)
		}
		if err := e.settleRetryWaits(workflowID, terminalStatus, "workflow ended before scheduled retry: "+runErr.Error()); err != nil {
			e.logger.Error("failed to settle retry waits for terminal workflow", "workflow_id", workflowID, "error", err)
		}
		return nil
	}
	if e.metrics != nil {
		e.metrics.WorkflowsCompleted.Inc("status", string(types.WorkflowSucceeded))
	}
	if err := e.transitionWorkflowStatusWithRetry(workflowID, types.WorkflowSucceeded, ""); err != nil {
		terminalErr := fmt.Errorf("persist workflow completed state: %w", err)
		e.logger.Error("failed to persist workflow completed state", "workflow_id", workflowID, "error", err)
		if failErr := e.transitionWorkflowStatusWithRetry(workflowID, types.WorkflowFailed, terminalErr.Error()); failErr != nil {
			e.logger.Error("failed to persist workflow completion persistence failure", "workflow_id", workflowID, "error", failErr)
		}
		return nil
	}
	e.logger.Info("workflow completed", "workflow_id", workflowID, "tasks", len(results))
	return nil
}

func (e *Engine) transitionWorkflowStatusWithRetry(workflowID string, to types.WorkflowStatus, errMsg string) error {
	if e.stateStore == nil {
		return errStateStoreNotConfigured
	}

	// Retry optimistic-lock conflicts against the latest persisted version.
	for i := 0; i < stateTransitionMaxAttempts; i++ {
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

		// Set started_at only on the first transition into RUNNING.
		if to == types.WorkflowRunning && current.StartedAt == nil {
			transition.StartedAt = &now
		}
		if isTerminalWorkflowStatus(to) {
			transition.FinishedAt = &now
		}

		if _, err := e.stateStore.TransitionWorkflowStatus(context.Background(), transition); err != nil {
			if errors.Is(err, repository.ErrVersionConflict) {
				time.Sleep(retryBackoff(i))
				continue
			}
			return err
		}
		return nil
	}

	return repository.ErrVersionConflict
}

// persistInitialWorkflow stores the workflow, task summaries, and immutable
// definition snapshot. Conflicts are retried only while no external work can run.
func (e *Engine) persistInitialWorkflow(ctx context.Context, workflowID string, sourceYAML []byte, dag *orchestrator.DAG, now time.Time, deadlines ...time.Time) error {
	deadline := now.Add(e.cfg.WorkflowTimeout)
	if len(deadlines) > 0 {
		deadline = deadlines[0]
	}
	definition, err := workflowDefinitionFromDAG(workflowID, sourceYAML, dag, now)
	if err != nil {
		return err
	}
	for attempt := 0; attempt < initialPersistMaxAttempts; attempt++ {
		err := e.stateStore.RunInTx(ctx, func(txCtx context.Context, tx repository.TxStore) error {
			if err := tx.SaveWorkflow(txCtx, repository.Workflow{
				WorkflowID:  workflowID,
				Status:      types.WorkflowPending,
				Version:     1,
				SubmittedAt: now,
				DeadlineAt:  &deadline,
				CreatedAt:   now,
				UpdatedAt:   now,
			}); err != nil {
				return err
			}
			if err := tx.SaveWorkflowDefinition(txCtx, definition); err != nil {
				return err
			}

			tasks := make([]orchestrator.TaskDef, 0, len(dag.Nodes))
			for _, node := range dag.Nodes {
				tasks = append(tasks, node.Task)
			}
			sort.Slice(tasks, func(i, j int) bool { return tasks[i].ID < tasks[j].ID })

			for _, task := range tasks {
				if err := tx.UpsertTask(txCtx, repository.WorkflowTask{
					WorkflowID:  workflowID,
					TaskID:      task.ID,
					Status:      types.TaskPending,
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
		if !errors.Is(err, repository.ErrVersionConflict) {
			return err
		}
		if attempt == initialPersistMaxAttempts-1 {
			return err
		}
		if err := waitForRetry(ctx, initialRetryBackoff(attempt, workflowID)); err != nil {
			return err
		}
	}
	return repository.ErrVersionConflict
}

// prepareTaskAttempt atomically creates a LAUNCH_PENDING attempt and moves the task
// summary to RUNNING before any process is allowed to start.
func (e *Engine) prepareTaskAttempt(ctx context.Context, workflowID, taskID string) error {
	for retry := 0; retry < initialPersistMaxAttempts; retry++ {
		current, err := e.getWorkflowTask(ctx, workflowID, taskID)
		if err != nil {
			return err
		}
		if current.Status != types.TaskPending && current.Status != types.TaskWaitingRetry {
			return fmt.Errorf("engine: task %s/%s is %s, cannot create attempt", workflowID, taskID, current.Status)
		}
		now := e.nowUTC()
		if current.Status == types.TaskWaitingRetry {
			if current.NextRunAt == nil || current.NextRunAt.After(now) {
				return fmt.Errorf("engine: task %s/%s retry is not due", workflowID, taskID)
			}
			if current.NextAttemptNumber == 0 {
				return fmt.Errorf("engine: task %s/%s retry plan has no next attempt number", workflowID, taskID)
			}
		}

		existing, err := e.stateStore.ListTaskAttempts(ctx, workflowID, taskID)
		if err != nil {
			return err
		}
		for _, attempt := range existing {
			if !repository.IsTerminalTaskAttemptStatus(attempt.Status) {
				return repository.ErrActiveTaskAttempt
			}
		}

		attemptNumber := uint32(len(existing) + 1)
		if current.Status == types.TaskWaitingRetry {
			attemptNumber = current.NextAttemptNumber
		}
		attempt := repository.TaskAttempt{
			AttemptID:        e.nextAttemptID(),
			WorkflowID:       workflowID,
			TaskID:           taskID,
			AttemptNumber:    attemptNumber,
			Status:           types.TaskAttemptLaunchPending,
			EngineInstanceID: e.instanceID,
			CreatedAt:        now,
			UpdatedAt:        now,
		}
		err = e.stateStore.RunInTx(ctx, func(txCtx context.Context, tx repository.TxStore) error {
			if err := tx.CreateTaskAttempt(txCtx, attempt); err != nil {
				return err
			}
			_, err := tx.TransitionTaskStatus(txCtx, repository.TaskStatusTransition{
				WorkflowID:      workflowID,
				TaskID:          taskID,
				ExpectedVersion: current.Version,
				ToStatus:        types.TaskRunning,
				CurrentStep:     "attempt-prepared",
				StartedAt:       &now,
				UpdatedAt:       now,
			})
			return err
		})
		if err == nil {
			e.attempts.remember(workflowID, taskID, attempt.AttemptID, e.execution.maxLogBytesPerAttempt())
			return nil
		}
		if !errors.Is(err, repository.ErrVersionConflict) {
			return err
		}
		if retry == initialPersistMaxAttempts-1 {
			return err
		}
		if err := waitForRetry(ctx, initialRetryBackoff(retry, workflowID+":"+taskID)); err != nil {
			return err
		}
	}
	return repository.ErrVersionConflict
}

// startTaskAttempt is the final persistence gate before executor launch.
// LAUNCH_PENDING means launch was never authorized; RUNNING means side effects may
// have started, so an unknown result must recover as LOST instead of replaying.
func (e *Engine) startTaskAttempt(ctx context.Context, workflowID, taskID string) error {
	attemptID, ok := e.attempts.activeID(workflowID, taskID)
	if !ok {
		return fmt.Errorf("engine: no prepared attempt for task %s/%s", workflowID, taskID)
	}
	for retry := 0; retry < stateTransitionMaxAttempts; retry++ {
		attempt, err := e.stateStore.GetTaskAttempt(ctx, attemptID)
		if err != nil {
			return err
		}
		if attempt.Status == types.TaskAttemptRunning {
			return nil
		}
		if attempt.Status != types.TaskAttemptLaunchPending {
			return fmt.Errorf("engine: attempt %s is %s, cannot launch", attemptID, attempt.Status)
		}
		now := time.Now().UTC()
		_, err = e.stateStore.TransitionTaskAttempt(ctx, repository.TaskAttemptTransition{
			AttemptID:                attemptID,
			ExpectedVersion:          attempt.Version,
			ExpectedEngineInstanceID: e.instanceID,
			ToStatus:                 types.TaskAttemptRunning,
			UpdatedAt:                now,
		})
		if err == nil {
			return nil
		}
		if !errors.Is(err, repository.ErrVersionConflict) {
			return err
		}
		if retry == stateTransitionMaxAttempts-1 {
			return err
		}
		if err := waitForRetry(ctx, retryBackoff(retry)); err != nil {
			return err
		}
	}
	return repository.ErrVersionConflict
}

func workflowDefinitionFromDAG(workflowID string, sourceYAML []byte, dag *orchestrator.DAG, createdAt time.Time) (repository.WorkflowDefinition, error) {
	if dag == nil || len(dag.Nodes) == 0 {
		return repository.WorkflowDefinition{}, errors.New("engine: empty DAG definition")
	}
	tasks := make([]orchestrator.TaskDef, 0, len(dag.Nodes))
	for _, node := range dag.Nodes {
		tasks = append(tasks, node.Task)
	}
	sort.Slice(tasks, func(i, j int) bool { return tasks[i].ID < tasks[j].ID })
	definition := repository.WorkflowDefinition{
		WorkflowID: workflowID,
		SourceYAML: append([]byte(nil), sourceYAML...),
		CreatedAt:  createdAt,
		Tasks:      make([]repository.WorkflowTaskDefinition, 0, len(tasks)),
	}
	for _, task := range tasks {
		dependsOn := append([]string(nil), task.DependsOn...)
		sort.Strings(dependsOn)
		var timeout *time.Duration
		if task.Timeout != nil {
			value := *task.Timeout
			timeout = &value
		}
		definition.Tasks = append(definition.Tasks, repository.WorkflowTaskDefinition{
			WorkflowID: workflowID,
			TaskID:     task.ID,
			WorkingDir: task.WorkingDir,
			Env:        cloneTaskEnv(task.Env),
			Script:     task.Script,
			Timeout:    timeout,
			DependsOn:  dependsOn,
			Retry:      cloneRetryPolicy(task.Retry),
			Executor:   task.Executor,
			Image:      task.Image,
		})
	}
	definition.DefinitionHash = canonicalDefinitionHash(definition.SourceYAML, definition.Tasks)
	return definition, nil
}

// canonicalDefinitionHash covers both the original YAML and the normalized
// fields that actually execute. Source YAML alone cannot attest a resolved
// default executor or image after an Engine restart.
func canonicalDefinitionHash(sourceYAML []byte, tasks []repository.WorkflowTaskDefinition) string {
	normalizedTasks := make([]repository.WorkflowTaskDefinition, len(tasks))
	for i, task := range tasks {
		task.Env = cloneTaskEnv(task.Env)
		normalizedTasks[i] = task
	}
	return canonicalDefinitionHashRaw(sourceYAML, normalizedTasks)
}

func canonicalDefinitionHashRaw(sourceYAML []byte, tasks []repository.WorkflowTaskDefinition) string {
	payload, err := json.Marshal(struct {
		SourceYAML []byte                              `json:"source_yaml"`
		Tasks      []repository.WorkflowTaskDefinition `json:"tasks"`
	}{SourceYAML: sourceYAML, Tasks: tasks})
	if err != nil {
		// All definition fields are serializable Go values. Retain a deterministic
		// fallback rather than silently omitting execution metadata.
		payload = append([]byte(nil), sourceYAML...)
		for _, task := range tasks {
			payload = append(payload, 0)
			payload = append(payload, task.TaskID...)
			payload = append(payload, 0)
			payload = append(payload, string(task.Executor)...)
			payload = append(payload, 0)
			payload = append(payload, task.Image...)
		}
	}
	return fmt.Sprintf("%x", sha256.Sum256(payload))
}

// canonicalDefinitionHashBeforeEmptyEnvNormalization reconstructs hashes
// written by the first Task env implementation, where an explicit `env: {}`
// was hashed as an empty object even though MySQL persisted it as NULL.
func canonicalDefinitionHashBeforeEmptyEnvNormalization(sourceYAML []byte, tasks []repository.WorkflowTaskDefinition) (string, bool) {
	var source struct {
		Tasks []struct {
			ID  string            `yaml:"id"`
			Env map[string]string `yaml:"env"`
		} `yaml:"tasks"`
	}
	if err := yaml.Unmarshal(sourceYAML, &source); err != nil {
		return "", false
	}
	explicitEmptyEnv := make(map[string]bool)
	seen := make(map[string]bool)
	for _, task := range source.Tasks {
		if task.ID == "" || seen[task.ID] {
			return "", false
		}
		seen[task.ID] = true
		if task.Env != nil && len(task.Env) == 0 {
			explicitEmptyEnv[task.ID] = true
		}
	}
	if len(explicitEmptyEnv) == 0 {
		return "", false
	}
	legacyTasks := make([]repository.WorkflowTaskDefinition, len(tasks))
	for i, task := range tasks {
		if explicitEmptyEnv[task.TaskID] && len(task.Env) == 0 {
			task.Env = map[string]string{}
		}
		legacyTasks[i] = task
	}
	return canonicalDefinitionHashRaw(sourceYAML, legacyTasks), true
}

// canonicalDefinitionHashV1 reproduces the canonical snapshot format used
// before Task working_dir and env were added. Recovery accepts this hash only
// when those newer fields are empty, so compatibility does not weaken their
// integrity coverage for newly submitted definitions.
func canonicalDefinitionHashV1(sourceYAML []byte, tasks []repository.WorkflowTaskDefinition) string {
	type taskDefinitionV1 struct {
		WorkflowID string
		TaskID     string
		Script     string
		Timeout    *time.Duration
		DependsOn  []string
		Retry      *types.RetryPolicy
		Executor   types.TaskExecutor
		Image      string
	}
	legacyTasks := make([]taskDefinitionV1, 0, len(tasks))
	for _, task := range tasks {
		legacyTasks = append(legacyTasks, taskDefinitionV1{
			WorkflowID: task.WorkflowID,
			TaskID:     task.TaskID,
			Script:     task.Script,
			Timeout:    task.Timeout,
			DependsOn:  task.DependsOn,
			Retry:      task.Retry,
			Executor:   task.Executor,
			Image:      task.Image,
		})
	}
	payload, err := json.Marshal(struct {
		SourceYAML []byte             `json:"source_yaml"`
		Tasks      []taskDefinitionV1 `json:"tasks"`
	}{SourceYAML: sourceYAML, Tasks: legacyTasks})
	if err != nil {
		payload = append([]byte(nil), sourceYAML...)
		for _, task := range legacyTasks {
			payload = append(payload, 0)
			payload = append(payload, task.TaskID...)
			payload = append(payload, 0)
			payload = append(payload, string(task.Executor)...)
			payload = append(payload, 0)
			payload = append(payload, task.Image...)
		}
	}
	return fmt.Sprintf("%x", sha256.Sum256(payload))
}

func definitionHashMatches(definition repository.WorkflowDefinition) bool {
	if definition.DefinitionHash == canonicalDefinitionHash(definition.SourceYAML, definition.Tasks) {
		return true
	}
	if hash, ok := canonicalDefinitionHashBeforeEmptyEnvNormalization(definition.SourceYAML, definition.Tasks); ok && definition.DefinitionHash == hash {
		return true
	}
	for _, task := range definition.Tasks {
		if task.WorkingDir != "" || len(task.Env) != 0 {
			return false
		}
	}
	return definition.DefinitionHash == canonicalDefinitionHashV1(definition.SourceYAML, definition.Tasks) ||
		definition.DefinitionHash == legacyDefinitionHash(definition.SourceYAML)
}

func legacyDefinitionHash(sourceYAML []byte) string {
	return fmt.Sprintf("%x", sha256.Sum256(sourceYAML))
}

func cloneRetryPolicy(policy *types.RetryPolicy) *types.RetryPolicy {
	if policy == nil {
		return nil
	}
	cloned := *policy
	cloned.RetryOn = append([]types.TaskFailureKind(nil), policy.RetryOn...)
	cloned.RetryExitCodes = append([]int(nil), policy.RetryExitCodes...)
	return &cloned
}

func cloneTaskEnv(env map[string]string) map[string]string {
	if len(env) == 0 {
		return nil
	}
	cloned := make(map[string]string, len(env))
	for key, value := range env {
		cloned[key] = value
	}
	return cloned
}

func retryBackoff(attempt int) time.Duration {
	// 1ms, 2ms, 4ms ... capped at 32ms; this path runs before external side effects.
	if attempt >= 5 {
		return 32 * time.Millisecond
	}
	delay := time.Millisecond << attempt
	return delay
}

func initialRetryBackoff(attempt int, workflowID string) time.Duration {
	// Add deterministic workflow-derived jitter so concurrent submissions do not
	// repeatedly collide on the same revision with identical backoff steps.
	var hash uint64 = 1469598103934665603
	for i := 0; i < len(workflowID); i++ {
		hash ^= uint64(workflowID[i])
		hash *= 1099511628211
	}
	return retryBackoff(attempt) + time.Duration(hash%7)*time.Millisecond
}

func waitForRetry(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (e *Engine) persistExecutionEvent(workflowID string, ev types.ExecutionEvent) error {
	if e.stateStore == nil {
		return errStateStoreNotConfigured
	}
	if ev.TaskID == "" {
		return nil
	}

	attemptID := ev.AttemptID
	if attemptID == "" {
		attemptID, _ = e.attempts.activeID(workflowID, ev.TaskID)
	}
	if isBoundedExecutionOutput(ev.Kind) {
		shouldPersistNow, err := e.attempts.retainOutputEvent(attemptID, ev)
		if err != nil {
			return err
		}
		if !shouldPersistNow {
			return nil
		}
	}
	return e.appendExecutionEvent(workflowID, attemptID, ev)
}

func isBoundedExecutionOutput(kind types.ExecutionEventKind) bool {
	return kind == types.ExecutionEventKindStdout || kind == types.ExecutionEventKindStderr
}

func (e *Engine) appendExecutionEvent(workflowID, attemptID string, ev types.ExecutionEvent) error {
	eventAt := ev.Timestamp.UTC()
	if eventAt.IsZero() {
		eventAt = time.Now().UTC()
	}
	return e.stateStore.AppendTaskLog(context.Background(), repository.TaskLog{
		WorkflowID: workflowID,
		TaskID:     ev.TaskID,
		AttemptID:  attemptID,
		Kind:       ev.Kind,
		Content:    ev.Content,
		ToolCall:   ev.ToolCall,
		OccurredAt: eventAt,
		CreatedAt:  eventAt,
	})
}

func (e *Engine) flushWorkflowLogRetention(workflowID string) {
	for _, flush := range e.attempts.flushLogRetention(workflowID) {
		if flush.droppedEvents > 0 {
			markerAt := flush.markerAt.UTC()
			if markerAt.IsZero() {
				markerAt = time.Now().UTC()
			}
			marker := types.ExecutionEvent{
				TaskID:    flush.taskID,
				AttemptID: flush.attemptID,
				Kind:      "log_truncated",
				Content:   fmt.Sprintf("execution log middle omitted: %d bytes across %d events; retained head and tail", flush.droppedBytes, flush.droppedEvents),
				Timestamp: markerAt,
			}
			if err := e.appendExecutionEvent(flush.workflowID, flush.attemptID, marker); err != nil {
				e.logger.Error("failed to persist execution log truncation marker", "workflow_id", workflowID, "task_id", flush.taskID, "attempt_id", flush.attemptID, "error", err)
			}
		}
		for _, ev := range flush.tail {
			if err := e.appendExecutionEvent(flush.workflowID, flush.attemptID, ev); err != nil {
				e.logger.Error("failed to persist retained execution log tail", "workflow_id", workflowID, "task_id", flush.taskID, "attempt_id", flush.attemptID, "error", err)
			}
		}
	}
}

func (e *Engine) persistTaskResult(workflowID string, result types.TaskResult) error {
	_, _, err := e.persistTaskResultWithRetry(workflowID, orchestrator.TaskDef{ID: result.TaskID}, result, nil)
	return err
}

// persistTaskResultWithRetry first persists the immutable attempt outcome. A
// retryable failure is then atomically summarized as WAITING_RETRY on the task;
// the old attempt remains terminal forever. Any persistence error is treated
// as final, never as permission to retry a possibly side-effecting command.
func (e *Engine) persistTaskResultWithRetry(workflowID string, taskDef orchestrator.TaskDef, result types.TaskResult, deadline *time.Time) (orchestrator.TaskResultAction, *retryPlan, error) {
	if e.stateStore == nil {
		return orchestrator.TaskResultFailure, nil, errStateStoreNotConfigured
	}
	if result.TaskID == "" {
		return orchestrator.TaskResultFailure, nil, nil
	}

	attemptID, ok := e.attempts.activeID(workflowID, result.TaskID)
	if !ok {
		// No process started if the LAUNCH_PENDING attempt was never created or scheduling
		// was cancelled before launch; only the task summary needs to converge.
		err := e.persistTaskResultWithoutAttempt(workflowID, result)
		return orchestrator.TaskResultFailure, nil, err
	}

	for retry := 0; retry < initialPersistMaxAttempts; retry++ {
		attempt, err := e.stateStore.GetTaskAttempt(context.Background(), attemptID)
		if err != nil {
			return orchestrator.TaskResultFailure, nil, err
		}
		if repository.IsTerminalTaskAttemptStatus(attempt.Status) {
			return orchestrator.TaskResultFailure, nil, fmt.Errorf("engine: attempt %s is already terminal (%s)", attemptID, attempt.Status)
		}
		current, err := e.getWorkflowTask(context.Background(), workflowID, result.TaskID)
		if err != nil {
			return orchestrator.TaskResultFailure, nil, err
		}
		attemptStatus, _, _, failureKind := taskResultOutcome(result)
		plan, delay, shouldRetry, err := e.retryPlanFor(taskDef, attempt, result, deadline)
		if err != nil {
			return orchestrator.TaskResultFailure, nil, err
		}
		if shouldRetry {
			plan.workflowID = workflowID
			plan.taskID = result.TaskID
			now := e.nowUTC()
			err = e.stateStore.RunInTx(context.Background(), func(txCtx context.Context, tx repository.TxStore) error {
				if _, err := tx.TransitionTaskAttempt(txCtx, repository.TaskAttemptTransition{
					AttemptID: attemptID, ExpectedVersion: attempt.Version, ExpectedEngineInstanceID: e.instanceID,
					ToStatus: attemptStatus, FailureKind: failureKind, ErrorSummary: result.Error,
					Output: result.Output, ExitCode: result.ExitCode, ExitSignal: result.ExitSignal,
					StartedAt: result.StartedAt, FinishedAt: &now, UpdatedAt: now,
				}); err != nil {
					return err
				}
				_, err := tx.TransitionTaskStatus(txCtx, repository.TaskStatusTransition{
					WorkflowID: workflowID, TaskID: result.TaskID, ExpectedVersion: current.Version,
					ToStatus: types.TaskWaitingRetry, CurrentStep: "retry-wait", Output: result.Output,
					Error: result.Error, NextRunAt: &plan.nextRunAt, NextAttemptNumber: attempt.AttemptNumber + 1,
					RetryFailureKind: failureKind, RetryDelay: delay, UpdatedAt: now,
				})
				return err
			})
			if err == nil {
				return orchestrator.TaskResultRetryWait, &plan, nil
			}
		} else {
			err = e.persistAttemptResult(workflowID, attemptID, result)
			if err == nil {
				if result.Success {
					return orchestrator.TaskResultSuccess, nil, nil
				}
				return orchestrator.TaskResultFailure, nil, nil
			}
		}
		if errors.Is(err, repository.ErrVersionConflict) && retry < initialPersistMaxAttempts-1 {
			time.Sleep(initialRetryBackoff(retry, workflowID+":"+result.TaskID))
			continue
		}
		if markErr := e.markAttemptPersistenceFailure(workflowID, result.TaskID, attemptID, err); markErr != nil {
			return orchestrator.TaskResultFailure, nil, fmt.Errorf("persist task result: %w; persist failure marker: %v", err, markErr)
		}
		return orchestrator.TaskResultFailure, nil, fmt.Errorf("persist task result: %w", err)
	}
	return orchestrator.TaskResultFailure, nil, repository.ErrVersionConflict
}

func (e *Engine) persistTaskResultWithoutAttempt(workflowID string, result types.TaskResult) error {
	for retry := 0; retry < stateTransitionMaxAttempts; retry++ {
		current, err := e.getWorkflowTask(context.Background(), workflowID, result.TaskID)
		if err != nil {
			return err
		}
		if current.Status == types.TaskSucceeded || current.Status == types.TaskFailed || current.Status == types.TaskCancelled {
			return nil
		}
		now := time.Now().UTC()
		status := types.TaskFailed
		step := "error-before-attempt"
		if result.FailureKind == types.TaskFailureCancelled {
			status = types.TaskCancelled
			step = "cancelled-before-attempt"
		}
		_, err = e.stateStore.TransitionTaskStatus(context.Background(), repository.TaskStatusTransition{
			WorkflowID:      workflowID,
			TaskID:          result.TaskID,
			ExpectedVersion: current.Version,
			ToStatus:        status,
			CurrentStep:     step,
			Output:          result.Output,
			Error:           result.Error,
			FinishedAt:      &now,
			UpdatedAt:       now,
		})
		if err == nil {
			return nil
		}
		if !errors.Is(err, repository.ErrVersionConflict) || retry == stateTransitionMaxAttempts-1 {
			return err
		}
		time.Sleep(retryBackoff(retry))
	}
	return repository.ErrVersionConflict
}

func (e *Engine) persistAttemptResult(workflowID, attemptID string, result types.TaskResult) error {
	for retry := 0; retry < initialPersistMaxAttempts; retry++ {
		attempt, err := e.stateStore.GetTaskAttempt(context.Background(), attemptID)
		if err != nil {
			return err
		}
		if repository.IsTerminalTaskAttemptStatus(attempt.Status) {
			return fmt.Errorf("engine: attempt %s is already terminal (%s)", attemptID, attempt.Status)
		}
		current, err := e.getWorkflowTask(context.Background(), workflowID, result.TaskID)
		if err != nil {
			return err
		}
		attemptStatus, taskStatus, step, failureKind := taskResultOutcome(result)
		now := time.Now().UTC()
		err = e.stateStore.RunInTx(context.Background(), func(txCtx context.Context, tx repository.TxStore) error {
			if _, err := tx.TransitionTaskAttempt(txCtx, repository.TaskAttemptTransition{
				AttemptID:                attemptID,
				ExpectedVersion:          attempt.Version,
				ExpectedEngineInstanceID: e.instanceID,
				ToStatus:                 attemptStatus,
				FailureKind:              failureKind,
				ErrorSummary:             result.Error,
				Output:                   result.Output,
				ExitCode:                 result.ExitCode,
				ExitSignal:               result.ExitSignal,
				StartedAt:                result.StartedAt,
				FinishedAt:               &now,
				UpdatedAt:                now,
			}); err != nil {
				return err
			}
			_, err := tx.TransitionTaskStatus(txCtx, repository.TaskStatusTransition{
				WorkflowID:      workflowID,
				TaskID:          result.TaskID,
				ExpectedVersion: current.Version,
				ToStatus:        taskStatus,
				CurrentStep:     step,
				Output:          result.Output,
				Error:           result.Error,
				FinishedAt:      &now,
				UpdatedAt:       now,
			})
			return err
		})
		if err == nil {
			return nil
		}
		if errors.Is(err, repository.ErrVersionConflict) && retry < initialPersistMaxAttempts-1 {
			time.Sleep(initialRetryBackoff(retry, workflowID+":"+result.TaskID))
			continue
		}
		if errors.Is(err, repository.ErrTaskAttemptOwnerMismatch) || errors.Is(err, repository.ErrTaskAttemptNotFound) {
			return err
		}
		if markErr := e.markAttemptPersistenceFailure(workflowID, result.TaskID, attemptID, err); markErr != nil {
			return fmt.Errorf("persist task result: %w; persist failure marker: %v", err, markErr)
		}
		return fmt.Errorf("persist task result: %w", err)
	}
	return repository.ErrVersionConflict
}

func (e *Engine) markAttemptPersistenceFailure(workflowID, taskID, attemptID string, cause error) error {
	attempt, err := e.stateStore.GetTaskAttempt(context.Background(), attemptID)
	if err != nil {
		return err
	}
	if repository.IsTerminalTaskAttemptStatus(attempt.Status) {
		return nil
	}
	task, err := e.getWorkflowTask(context.Background(), workflowID, taskID)
	if err != nil {
		return err
	}
	if task.Status != types.TaskRunning && task.Status != types.TaskPending {
		return fmt.Errorf("engine: cannot mark persistence failure for task in %s", task.Status)
	}
	now := time.Now().UTC()
	return e.stateStore.RunInTx(context.Background(), func(txCtx context.Context, tx repository.TxStore) error {
		if _, err := tx.TransitionTaskAttempt(txCtx, repository.TaskAttemptTransition{
			AttemptID:                attemptID,
			ExpectedVersion:          attempt.Version,
			ExpectedEngineInstanceID: e.instanceID,
			ToStatus:                 types.TaskAttemptPersistenceFailed,
			FailureKind:              types.TaskFailureStatePersistence,
			ErrorSummary:             cause.Error(),
			FinishedAt:               &now,
			UpdatedAt:                now,
		}); err != nil {
			return err
		}
		_, err := tx.TransitionTaskStatus(txCtx, repository.TaskStatusTransition{
			WorkflowID:      workflowID,
			TaskID:          taskID,
			ExpectedVersion: task.Version,
			ToStatus:        types.TaskFailed,
			CurrentStep:     "persistence-failed",
			Error:           cause.Error(),
			FinishedAt:      &now,
			UpdatedAt:       now,
		})
		return err
	})
}

func taskResultOutcome(result types.TaskResult) (types.TaskAttemptStatus, types.TaskStatus, string, types.TaskFailureKind) {
	if result.Success {
		return types.TaskAttemptSucceeded, types.TaskSucceeded, "finish", types.TaskFailureNone
	}
	kind := result.FailureKind
	if kind == types.TaskFailureNone {
		kind = types.TaskFailureExecution
	}
	switch kind {
	case types.TaskFailureStart:
		return types.TaskAttemptStartFailed, types.TaskFailed, "start-failed", kind
	case types.TaskFailureTimeout:
		return types.TaskAttemptTimedOut, types.TaskFailed, "timed-out", kind
	case types.TaskFailureCancelled:
		return types.TaskAttemptCancelled, types.TaskCancelled, "cancelled", kind
	case types.TaskFailureStatePersistence:
		return types.TaskAttemptPersistenceFailed, types.TaskFailed, "persistence-failed", kind
	case types.TaskFailureLost:
		return types.TaskAttemptLost, types.TaskFailed, "lost", kind
	case types.TaskFailureAbandoned:
		return types.TaskAttemptAbandoned, types.TaskFailed, "abandoned", kind
	default:
		return types.TaskAttemptFailed, types.TaskFailed, "error", kind
	}
}

func isTerminalWorkflowStatus(status types.WorkflowStatus) bool {
	return status == types.WorkflowSucceeded || status == types.WorkflowFailed || status == types.WorkflowCancelled
}

// taskSnapshotToResult converts a persisted task summary to the public TaskResult view.
func taskSnapshotToResult(task repository.WorkflowTask) types.TaskResult {
	result := types.TaskResult{
		ExecutorID: task.TaskID,
		TaskID:     task.TaskID,
		Output:     task.Output,
		Error:      task.Error,
	}
	switch task.Status {
	case types.TaskSucceeded:
		result.Success = true
	case types.TaskFailed:
		result.Success = false
	default:
		result.Success = false
	}
	return result
}
