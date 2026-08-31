package engine

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/nexus-ops/nexus-ops/internal/orchestrator"
	"github.com/nexus-ops/nexus-ops/internal/repository"
	"github.com/nexus-ops/nexus-ops/pkg/types"
)

// retryPlan is an in-memory wake-up index for a persisted WAITING_RETRY task.
// The durable task snapshot remains authoritative if timers are lost or fire twice.
type retryPlan struct {
	workflowID string
	taskID     string
	nextRunAt  time.Time
	delay      time.Duration
}

func retryAllowed(policy *types.RetryPolicy, attempt repository.TaskAttempt, result types.TaskResult) bool {
	if result.Success || policy == nil || policy.MaxAttempts <= attempt.AttemptNumber {
		return false
	}
	kind := result.FailureKind
	if kind == types.TaskFailureNone {
		kind = types.TaskFailureExecution
	}
	// Never retry cancelled work or outcomes whose side effects are uncertain.
	switch kind {
	case types.TaskFailureCancelled, types.TaskFailureLost, types.TaskFailureStatePersistence:
		return false
	}
	allowed := false
	for _, configured := range policy.RetryOn {
		if configured == kind {
			allowed = true
			break
		}
	}
	if !allowed {
		return false
	}
	if kind == types.TaskFailureExitNonZero {
		if result.ExitCode == nil {
			return false
		}
		for _, code := range policy.RetryExitCodes {
			if code == *result.ExitCode {
				return true
			}
		}
		return false
	}
	return true
}

func (e *Engine) retryPlanFor(task orchestrator.TaskDef, attempt repository.TaskAttempt, result types.TaskResult, deadline *time.Time) (retryPlan, time.Duration, bool, error) {
	if !retryAllowed(task.Retry, attempt, result) {
		return retryPlan{}, 0, false, nil
	}
	delay, err := retryDelay(task.Retry, attempt.AttemptNumber, e.retryRandom())
	if err != nil {
		return retryPlan{}, 0, false, err
	}
	now := e.nowUTC()
	next := now.Add(delay)
	if deadline != nil && !deadline.After(next) {
		return retryPlan{}, 0, false, nil
	}
	return retryPlan{taskID: task.ID, nextRunAt: next, delay: delay}, delay, true, nil
}

// retryDelay implements bounded exponential backoff. attemptNumber is the
// completed attempt, so attempt 1 uses initial_backoff. Jitter remains inside
// [0, max_backoff] and is injectable through Engine.retryRandom for tests.
func retryDelay(policy *types.RetryPolicy, attemptNumber uint32, random float64) (time.Duration, error) {
	if policy == nil || policy.InitialBackoff <= 0 || policy.MaxBackoff < policy.InitialBackoff || policy.Multiplier < 1 {
		return 0, fmt.Errorf("engine: invalid retry policy")
	}
	base := float64(policy.InitialBackoff)
	for i := uint32(1); i < attemptNumber; i++ {
		if base >= float64(policy.MaxBackoff) || base > float64(math.MaxInt64)/policy.Multiplier {
			base = float64(policy.MaxBackoff)
			break
		}
		base *= policy.Multiplier
		if base > float64(policy.MaxBackoff) {
			base = float64(policy.MaxBackoff)
			break
		}
	}
	if random < 0 {
		random = 0
	}
	if random > 1 {
		random = 1
	}
	factor := 1 + ((2*random)-1)*policy.Jitter
	delay := base * factor
	if delay < 0 {
		delay = 0
	}
	if delay > float64(policy.MaxBackoff) {
		delay = float64(policy.MaxBackoff)
	}
	if delay > float64(math.MaxInt64) {
		return 0, fmt.Errorf("engine: retry delay overflows duration")
	}
	return time.Duration(delay), nil
}

func (e *Engine) nowUTC() time.Time {
	if e.now == nil {
		return time.Now().UTC()
	}
	return e.now().UTC()
}

func (e *Engine) retryRandom() float64 {
	if e.random == nil {
		return 0.5
	}
	return e.random()
}

// scheduleRetryPlans uses timers only as a wake-up optimization. The task
// snapshot's WAITING_RETRY + next_run_at remains the durable source of truth.
func (e *Engine) scheduleRetryPlans(plans []retryPlan) {
	for _, plan := range plans {
		if plan.workflowID == "" || plan.taskID == "" || plan.nextRunAt.IsZero() {
			continue
		}
		plan := plan
		go func() {
			delay := plan.nextRunAt.Sub(e.nowUTC())
			if delay < 0 {
				delay = 0
			}
			timer := time.NewTimer(delay)
			defer timer.Stop()
			select {
			case <-e.lifecycle.done():
				return
			case <-timer.C:
				e.launchRetryWorkflow(plan.workflowID, plan.taskID)
			}
		}()
	}
}

// launchRetryWorkflow re-reads durable state after every wake-up. Duplicate
// timers and restart recovery can therefore race harmlessly: only WAITING_RETRY
// tasks that are due can pass prepareTaskAttempt's transaction gate.
func (e *Engine) launchRetryWorkflow(workflowID, taskID string) {
	if e.lifecycle.stopped() {
		return
	}
	workflow, err := e.stateStore.GetWorkflow(context.Background(), workflowID)
	if err != nil || workflow.Status != types.WorkflowRunning {
		return
	}
	if workflow.DeadlineAt != nil && !workflow.DeadlineAt.After(e.nowUTC()) {
		_ = e.failExpiredRetryWait(workflowID, taskID, "workflow deadline elapsed before retry")
		return
	}
	task, err := e.getWorkflowTask(context.Background(), workflowID, taskID)
	if err != nil || task.Status != types.TaskWaitingRetry || task.NextRunAt == nil {
		return
	}
	if task.NextRunAt.After(e.nowUTC()) {
		e.scheduleRetryPlans([]retryPlan{{workflowID: workflowID, taskID: taskID, nextRunAt: *task.NextRunAt}})
		return
	}
	definition, err := e.stateStore.GetWorkflowDefinition(context.Background(), workflowID)
	if err != nil {
		_ = e.failExpiredRetryWait(workflowID, taskID, "retry definition snapshot unavailable: "+err.Error())
		return
	}
	dag, err := dagFromDefinition(definition)
	if err != nil {
		_ = e.failExpiredRetryWait(workflowID, taskID, "retry definition snapshot invalid: "+err.Error())
		return
	}
	tasks, err := e.stateStore.GetWorkflowTasks(context.Background(), workflowID)
	if err != nil {
		return
	}
	completed := make(map[string]bool)
	var deferredPlans []retryPlan
	now := e.nowUTC()
	for _, snapshot := range tasks {
		if snapshot.Status == types.TaskSucceeded {
			completed[snapshot.TaskID] = true
		}
		if snapshot.Status == types.TaskWaitingRetry && snapshot.NextRunAt != nil && snapshot.NextRunAt.After(now) {
			deferredPlans = append(deferredPlans, retryPlan{
				workflowID: workflowID,
				taskID:     snapshot.TaskID,
				nextRunAt:  *snapshot.NextRunAt,
			})
		}
	}
	if err := markCompletedNodes(dag, completed); err != nil {
		_ = e.failExpiredRetryWait(workflowID, taskID, "retry dependency snapshot invalid: "+err.Error())
		return
	}
	e.startWorkflowRun(workflowID, dag, deferredPlans)
}

func (e *Engine) startWorkflowRun(workflowID string, dag *orchestrator.DAG, deferredPlans []retryPlan) {
	// Share SubmitWorkflow's submission gate so every registered run is visible
	// to lifecycle shutdown before the WaitGroup can be observed.
	releaseSubmission, err := e.lifecycle.guardSubmission()
	if err != nil {
		return
	}
	defer releaseSubmission()
	workflowCtx, registered := e.lifecycle.registerRun(workflowID)
	if !registered {
		return
	}
	e.subscribers.openWorkflow(workflowID)
	go func() {
		plans := e.runWorkflow(workflowCtx, workflowID, dag, deferredPlans)
		e.lifecycle.finishRun(workflowID)
		e.scheduleRetryPlans(plans)
	}()
}

func (e *Engine) failExpiredRetryWait(workflowID, taskID, reason string) error {
	task, err := e.getWorkflowTask(context.Background(), workflowID, taskID)
	if err != nil || task.Status != types.TaskWaitingRetry {
		return err
	}
	now := e.nowUTC()
	if _, err := e.stateStore.TransitionTaskStatus(context.Background(), repository.TaskStatusTransition{
		WorkflowID: workflowID, TaskID: taskID, ExpectedVersion: task.Version,
		ToStatus: types.TaskFailed, CurrentStep: "retry-deadline-elapsed", Error: reason,
		FinishedAt: &now, UpdatedAt: now,
	}); err != nil {
		return err
	}
	return e.transitionWorkflowStatusWithRetry(workflowID, types.WorkflowFailed, reason)
}

// settleRetryWaits prevents a terminal workflow from retaining executable
// waiting plans. It is deliberately not used by normal Shutdown, where plans
// must survive for the next Engine instance.
func (e *Engine) settleRetryWaits(workflowID string, workflowStatus types.WorkflowStatus, reason string) error {
	tasks, err := e.stateStore.GetWorkflowTasks(context.Background(), workflowID)
	if err != nil {
		return err
	}
	target := types.TaskFailed
	if workflowStatus == types.WorkflowCancelled {
		target = types.TaskCancelled
	}
	now := e.nowUTC()
	for _, task := range tasks {
		if task.Status != types.TaskWaitingRetry {
			continue
		}
		if _, err := e.stateStore.TransitionTaskStatus(context.Background(), repository.TaskStatusTransition{
			WorkflowID: workflowID, TaskID: task.TaskID, ExpectedVersion: task.Version,
			ToStatus: target, CurrentStep: "retry-blocked", Error: reason, FinishedAt: &now, UpdatedAt: now,
		}); err != nil && !errors.Is(err, repository.ErrVersionConflict) {
			return err
		}
	}
	return nil
}
