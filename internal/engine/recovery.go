package engine

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/nexus-ops/nexus-ops/internal/orchestrator"
	"github.com/nexus-ops/nexus-ops/internal/repository"
	"github.com/nexus-ops/nexus-ops/pkg/types"
)

// Recover scans workflows left non-terminal by a previous Engine process.
// PENDING tasks may be resumed, while LAUNCH_PENDING/RUNNING attempts are explicitly
// resolved instead of replayed. NewWithStore runs recovery before accepting submissions.
func (e *Engine) Recover(ctx context.Context) error {
	if e.stateStore == nil {
		return errStateStoreNotConfigured
	}
	if ctx == nil {
		ctx = context.Background()
	}
	workflows, err := e.stateStore.ListRecoverableWorkflows(ctx)
	if err != nil {
		return err
	}
	for _, workflow := range workflows {
		if err := e.recoverWorkflow(ctx, workflow); err != nil {
			return fmt.Errorf("recover workflow %s: %w", workflow.WorkflowID, err)
		}
	}
	return nil
}

func (e *Engine) recoverWorkflow(ctx context.Context, workflow repository.Workflow) error {
	activeAttempts, err := e.stateStore.ListActiveTaskAttempts(ctx, workflow.WorkflowID)
	if err != nil {
		return err
	}
	for _, attempt := range activeAttempts {
		if attempt.EngineInstanceID == e.instanceID {
			// A repeated Recover call must not treat attempts owned by this Engine as stale.
			return nil
		}
	}
	if len(activeAttempts) > 0 {
		terminalReason, err := e.recoverActiveAttempts(ctx, workflow, activeAttempts)
		if err != nil {
			return err
		}
		if terminalReason != "" {
			if err := e.settleRetryWaits(workflow.WorkflowID, types.WorkflowFailed, "recovery: "+terminalReason); err != nil {
				return err
			}
			return e.transitionWorkflowStatusWithRetry(workflow.WorkflowID, types.WorkflowFailed, "recovery: "+terminalReason)
		}
	}

	workflow, err = e.stateStore.GetWorkflow(ctx, workflow.WorkflowID)
	if err != nil {
		return err
	}
	if isTerminalWorkflowStatus(workflow.Status) {
		return nil
	}

	definition, err := e.stateStore.GetWorkflowDefinition(ctx, workflow.WorkflowID)
	if err != nil {
		return e.failRecoveryWorkflow(workflow.WorkflowID, fmt.Sprintf("definition snapshot unavailable: %v", err))
	}
	canonicalHash := canonicalDefinitionHash(definition.SourceYAML, definition.Tasks)
	if definition.DefinitionHash != canonicalHash && definition.DefinitionHash != legacyDefinitionHash(definition.SourceYAML) {
		return e.failRecoveryWorkflow(workflow.WorkflowID, "definition snapshot hash mismatch")
	}
	dag, err := dagFromDefinition(definition)
	if err != nil {
		return e.failRecoveryWorkflow(workflow.WorkflowID, fmt.Sprintf("definition snapshot invalid: %v", err))
	}

	tasks, err := e.stateStore.GetWorkflowTasks(ctx, workflow.WorkflowID)
	if err != nil {
		return err
	}
	completed, terminalStatus, reason, err := e.classifyRecoveryTasks(ctx, workflow.WorkflowID, definition, tasks)
	if err != nil {
		return e.failRecoveryWorkflow(workflow.WorkflowID, err.Error())
	}
	if terminalStatus != "" {
		for _, task := range tasks {
			if task.Status == types.TaskWaitingRetry {
				if err := e.finalizeRetryWaitTask(workflow.WorkflowID, task.TaskID, "recovery: "+reason); err != nil {
					return err
				}
			}
		}
		return e.transitionWorkflowStatusWithRetry(workflow.WorkflowID, terminalStatus, reason)
	}
	// WAITING_RETRY is durable state for a future attempt. Recovery rebuilds only
	// the wake-up timer and never treats it as PENDING or replays a previous attempt.
	var retryPlans []retryPlan
	for _, task := range tasks {
		if task.Status == types.TaskWaitingRetry {
			if task.NextRunAt == nil {
				return e.failRecoveryWorkflow(workflow.WorkflowID, fmt.Sprintf("retry wait task %q lacks next_run_at", task.TaskID))
			}
			if workflow.DeadlineAt != nil && !workflow.DeadlineAt.After(e.nowUTC()) {
				return e.failExpiredRetryWait(workflow.WorkflowID, task.TaskID, "recovery: workflow deadline elapsed before retry")
			}
			retryPlans = append(retryPlans, retryPlan{workflowID: workflow.WorkflowID, taskID: task.TaskID, nextRunAt: *task.NextRunAt})
		}
	}
	if len(retryPlans) > 0 {
		if workflow.Status == types.WorkflowPending {
			if err := e.transitionWorkflowStatusWithRetry(workflow.WorkflowID, types.WorkflowRunning, ""); err != nil {
				return err
			}
		}
		e.scheduleRetryPlans(retryPlans)
		return nil
	}
	if err := markCompletedNodes(dag, completed); err != nil {
		return e.failRecoveryWorkflow(workflow.WorkflowID, err.Error())
	}
	if dag.Done() {
		return e.transitionWorkflowStatusWithRetry(workflow.WorkflowID, types.WorkflowSucceeded, "")
	}
	if workflow.Status == types.WorkflowPending {
		if err := e.transitionWorkflowStatusWithRetry(workflow.WorkflowID, types.WorkflowRunning, ""); err != nil {
			return err
		}
	}
	e.startRecoveredRun(workflow.WorkflowID, dag)
	return nil
}

// recoverActiveAttempts resolves stale active attempts before deciding whether
// the workflow can continue. A single LOST or non-retryable ABANDONED attempt
// makes the whole workflow terminal, so no retry wait may survive it.
func (e *Engine) recoverActiveAttempts(ctx context.Context, workflow repository.Workflow, attempts []repository.TaskAttempt) (string, error) {
	definition, err := e.stateStore.GetWorkflowDefinition(ctx, workflow.WorkflowID)
	if err != nil {
		if err := e.resolveRecoveredAttempts(ctx, attempts, nil); err != nil {
			return "", err
		}
		return fmt.Sprintf("definition snapshot unavailable: %v", err), nil
	}
	tasks := make(map[string]orchestrator.TaskDef, len(definition.Tasks))
	for _, task := range definition.Tasks {
		tasks[task.TaskID] = orchestrator.TaskDef{ID: task.TaskID, Retry: task.Retry}
	}

	plans := make(map[string]retryPlan, len(attempts))
	var reasons []string
	for _, attempt := range attempts {
		if attempt.Status != types.TaskAttemptLaunchPending {
			reasons = append(reasons, fmt.Sprintf("attempt %s lost after launch was authorized", attempt.AttemptID))
			continue
		}
		task, ok := tasks[attempt.TaskID]
		if !ok {
			reasons = append(reasons, fmt.Sprintf("attempt %s has no task definition", attempt.AttemptID))
			continue
		}
		plan, _, retryable, err := e.retryPlanFor(task, attempt, types.TaskResult{
			TaskID:      attempt.TaskID,
			FailureKind: types.TaskFailureAbandoned,
		}, workflow.DeadlineAt)
		if err != nil {
			reasons = append(reasons, fmt.Sprintf("attempt %s has invalid abandoned retry policy: %v", attempt.AttemptID, err))
			continue
		}
		if !retryable {
			reasons = append(reasons, fmt.Sprintf("attempt %s abandoned before process launch is not retryable", attempt.AttemptID))
			continue
		}
		plans[attempt.AttemptID] = plan
	}

	if len(reasons) > 0 {
		if err := e.resolveRecoveredAttempts(ctx, attempts, nil); err != nil {
			return "", err
		}
		return joinRecoveryReasons(reasons), nil
	}
	for _, attempt := range attempts {
		plan := plans[attempt.AttemptID]
		if err := e.resolveRecoveredAttempt(ctx, attempt, &plan); err != nil {
			return "", err
		}
	}
	return "", nil
}

func (e *Engine) resolveRecoveredAttempts(ctx context.Context, attempts []repository.TaskAttempt, plan *retryPlan) error {
	for _, attempt := range attempts {
		if err := e.resolveRecoveredAttempt(ctx, attempt, plan); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) resolveRecoveredAttempt(ctx context.Context, attempt repository.TaskAttempt, retry *retryPlan) error {
	task, err := e.getWorkflowTask(ctx, attempt.WorkflowID, attempt.TaskID)
	if err != nil {
		return err
	}
	now := e.nowUTC()
	attemptStatus := types.TaskAttemptLost
	failureKind := types.TaskFailureLost
	reason := "recovery: previous Engine exited after launch was authorized; execution result is unknown and may have side effects"
	if attempt.Status == types.TaskAttemptLaunchPending {
		attemptStatus = types.TaskAttemptAbandoned
		failureKind = types.TaskFailureAbandoned
		reason = "recovery: previous Engine exited before executor was authorized to launch a process"
	}
	return e.stateStore.RunInTx(ctx, func(txCtx context.Context, tx repository.TxStore) error {
		if _, err := tx.TransitionTaskAttempt(txCtx, repository.TaskAttemptTransition{
			AttemptID:       attempt.AttemptID,
			ExpectedVersion: attempt.Version,
			ToStatus:        attemptStatus,
			FailureKind:     failureKind,
			ErrorSummary:    reason,
			FinishedAt:      &now,
			RecoveredAt:     &now,
			RecoveryReason:  reason,
			UpdatedAt:       now,
		}); err != nil {
			return err
		}
		if task.Status == types.TaskSucceeded || task.Status == types.TaskFailed || task.Status == types.TaskCancelled {
			return nil
		}
		transition := repository.TaskStatusTransition{
			WorkflowID: task.WorkflowID, TaskID: task.TaskID, ExpectedVersion: task.Version,
			ToStatus: types.TaskFailed, CurrentStep: "recovery-" + string(attemptStatus),
			Error: reason, FinishedAt: &now, UpdatedAt: now,
		}
		if retry != nil && attemptStatus == types.TaskAttemptAbandoned {
			transition.ToStatus = types.TaskWaitingRetry
			transition.CurrentStep = "recovery-abandoned-retry-wait"
			transition.FinishedAt = nil
			transition.NextRunAt = &retry.nextRunAt
			transition.NextAttemptNumber = attempt.AttemptNumber + 1
			transition.RetryFailureKind = failureKind
			transition.RetryDelay = retry.delay
		}
		_, err := tx.TransitionTaskStatus(txCtx, transition)
		return err
	})
}

func (e *Engine) classifyRecoveryTasks(ctx context.Context, workflowID string, definition repository.WorkflowDefinition, tasks []repository.WorkflowTask) (map[string]bool, types.WorkflowStatus, string, error) {
	byID := make(map[string]repository.WorkflowTask, len(tasks))
	for _, task := range tasks {
		byID[task.TaskID] = task
	}
	if len(byID) != len(definition.Tasks) {
		return nil, "", "", errors.New("recovery: task snapshots do not match definition")
	}
	completed := make(map[string]bool, len(tasks))
	for _, taskDef := range definition.Tasks {
		task, ok := byID[taskDef.TaskID]
		if !ok {
			return nil, "", "", fmt.Errorf("recovery: task snapshot %q is missing", taskDef.TaskID)
		}
		switch task.Status {
		case types.TaskPending:
			attempts, err := e.stateStore.ListTaskAttempts(ctx, workflowID, task.TaskID)
			if err != nil {
				return nil, "", "", err
			}
			if len(attempts) != 0 {
				return nil, "", "", fmt.Errorf("recovery: idle task %q has historical attempt state", task.TaskID)
			}
		case types.TaskSucceeded:
			attempts, err := e.stateStore.ListTaskAttempts(ctx, workflowID, task.TaskID)
			if err != nil {
				return nil, "", "", err
			}
			if len(attempts) == 0 || attempts[len(attempts)-1].Status != types.TaskAttemptSucceeded {
				return nil, "", "", fmt.Errorf("recovery: finished task %q lacks a succeeded attempt", task.TaskID)
			}
			completed[task.TaskID] = true
		case types.TaskCancelled:
			return nil, types.WorkflowCancelled, "recovery: task cancellation was already persisted", nil
		case types.TaskFailed:
			return nil, types.WorkflowFailed, "recovery: task failure was already persisted", nil
		case types.TaskRunning:
			return nil, "", "", fmt.Errorf("recovery: task %q is RUNNING without an active attempt", task.TaskID)
		case types.TaskWaitingRetry:
			if task.NextRunAt == nil || task.NextAttemptNumber == 0 {
				return nil, types.WorkflowFailed, fmt.Sprintf("recovery: retry wait task %q has incomplete retry plan", task.TaskID), nil
			}
			attempts, err := e.stateStore.ListTaskAttempts(ctx, workflowID, task.TaskID)
			if err != nil {
				return nil, "", "", err
			}
			if len(attempts) == 0 {
				return nil, types.WorkflowFailed, fmt.Sprintf("recovery: retry wait task %q has no completed attempt", task.TaskID), nil
			}
			var policy *types.RetryPolicy
			for _, definitionTask := range definition.Tasks {
				if definitionTask.TaskID == task.TaskID {
					policy = definitionTask.Retry
					break
				}
			}
			last := attempts[len(attempts)-1]
			result := types.TaskResult{TaskID: task.TaskID, FailureKind: last.FailureKind, ExitCode: last.ExitCode}
			if !repository.IsTerminalTaskAttemptStatus(last.Status) || last.Status == types.TaskAttemptSucceeded ||
				policy == nil || task.NextAttemptNumber != last.AttemptNumber+1 || !retryAllowed(policy, last, result) {
				return nil, types.WorkflowFailed, fmt.Sprintf("recovery: retry wait task %q has invalid or non-retryable plan", task.TaskID), nil
			}
			if task.NextAttemptNumber > policy.MaxAttempts {
				return nil, types.WorkflowFailed, fmt.Sprintf("recovery: retry wait task %q exceeds max attempts", task.TaskID), nil
			}
		default:
			return nil, "", "", fmt.Errorf("recovery: task %q has unknown status %q", task.TaskID, task.Status)
		}
	}
	return completed, "", "", nil
}

func (e *Engine) failRecoveryWorkflow(workflowID, reason string) error {
	return e.transitionWorkflowStatusWithRetry(workflowID, types.WorkflowFailed, "recovery: "+reason)
}

func (e *Engine) finalizeRetryWaitTask(workflowID, taskID, reason string) error {
	task, err := e.getWorkflowTask(context.Background(), workflowID, taskID)
	if err != nil || task.Status != types.TaskWaitingRetry {
		return err
	}
	now := e.nowUTC()
	_, err = e.stateStore.TransitionTaskStatus(context.Background(), repository.TaskStatusTransition{
		WorkflowID: workflowID, TaskID: taskID, ExpectedVersion: task.Version,
		ToStatus: types.TaskFailed, CurrentStep: "retry-recovery-failed", Error: reason,
		FinishedAt: &now, UpdatedAt: now,
	})
	return err
}

func (e *Engine) startRecoveredRun(workflowID string, dag *orchestrator.DAG) {
	e.startWorkflowRun(workflowID, dag, nil)
}

func dagFromDefinition(definition repository.WorkflowDefinition) (*orchestrator.DAG, error) {
	tasks := make([]orchestrator.TaskDef, 0, len(definition.Tasks))
	for _, task := range definition.Tasks {
		var timeout *time.Duration
		if task.Timeout != nil {
			value := *task.Timeout
			timeout = &value
		}
		tasks = append(tasks, orchestrator.TaskDef{
			ID:         task.TaskID,
			WorkingDir: task.WorkingDir,
			Env:        cloneTaskEnv(task.Env),
			Script:     task.Script,
			Timeout:    timeout,
			DependsOn:  append([]string(nil), task.DependsOn...),
			Retry:      cloneRetryPolicy(task.Retry),
			Executor:   task.Executor,
			Image:      task.Image,
		})
	}
	return orchestrator.BuildDAG(orchestrator.WorkflowDef{Tasks: tasks})
}

func markCompletedNodes(dag *orchestrator.DAG, completed map[string]bool) error {
	for len(completed) > 0 {
		ready := dag.Ready()
		sort.Strings(ready)
		progressed := false
		for _, taskID := range ready {
			if !completed[taskID] {
				continue
			}
			if _, err := dag.MarkDone(taskID); err != nil {
				return err
			}
			delete(completed, taskID)
			progressed = true
		}
		if !progressed {
			return errors.New("recovery: completed task states violate persisted dependency order")
		}
	}
	return nil
}

func joinRecoveryReasons(reasons []string) string {
	sort.Strings(reasons)
	if len(reasons) == 0 {
		return ""
	}
	result := reasons[0]
	for _, reason := range reasons[1:] {
		result += "; " + reason
	}
	return result
}
