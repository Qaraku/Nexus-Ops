package engine

import (
	"context"
	"errors"
	"fmt"

	"github.com/nexus-ops/nexus-ops/internal/repository"
	"github.com/nexus-ops/nexus-ops/pkg/types"
)

// WorkflowState is the public snapshot view of a workflow execution.
type WorkflowState struct {
	ID      string
	Status  types.WorkflowStatus
	Results []types.TaskResult
	Error   string
}

// GetWorkflowSnapshot returns the latest persisted workflow and task snapshot.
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

// GetWorkflowDefinition returns the immutable submission snapshot used for
// recovery and for exposing the retry policy of an already submitted workflow.
func (e *Engine) GetWorkflowDefinition(ctx context.Context, workflowID string) (repository.WorkflowDefinition, error) {
	if e.stateStore == nil {
		return repository.WorkflowDefinition{}, errStateStoreNotConfigured
	}
	if workflowID == "" {
		return repository.WorkflowDefinition{}, errors.New("engine: workflow id is required")
	}
	definition, err := e.stateStore.GetWorkflowDefinition(ctx, workflowID)
	if err != nil {
		return repository.WorkflowDefinition{}, fmt.Errorf("engine: get workflow definition %q: %w", workflowID, err)
	}
	return definition, nil
}

// ListTaskAttempts returns the full execution history for a task, not only its latest summary state.
func (e *Engine) ListTaskAttempts(ctx context.Context, workflowID, taskID string) ([]repository.TaskAttempt, error) {
	if e.stateStore == nil {
		return nil, errStateStoreNotConfigured
	}
	if workflowID == "" || taskID == "" {
		return nil, errors.New("engine: workflow id and task id are required")
	}
	attempts, err := e.stateStore.ListTaskAttempts(ctx, workflowID, taskID)
	if err != nil {
		return nil, fmt.Errorf("engine: list task attempts %q/%q: %w", workflowID, taskID, err)
	}
	return attempts, nil
}

// ListTaskAttemptLogs preserves the historical head-first query used by
// existing internal callers. New user-facing queries should use QueryTaskAttemptLogs.
func (e *Engine) ListTaskAttemptLogs(ctx context.Context, attemptID string, limit int) ([]repository.TaskLog, error) {
	if e.stateStore == nil {
		return nil, errStateStoreNotConfigured
	}
	if attemptID == "" {
		return nil, errors.New("engine: attempt id is required")
	}
	logs, err := e.stateStore.ListTaskAttemptLogs(ctx, attemptID, limit)
	if err != nil {
		return nil, fmt.Errorf("engine: list task attempt logs %q: %w", attemptID, err)
	}
	return logs, nil
}

// QueryTaskAttemptLogs returns one bounded chronological page. An empty
// direction defaults to backward so the first page contains the latest failure
// context while still rendering oldest-to-newest within that page.
func (e *Engine) QueryTaskAttemptLogs(ctx context.Context, attemptID string, query repository.TaskLogQuery) (repository.TaskLogPage, error) {
	if e.stateStore == nil {
		return repository.TaskLogPage{}, errStateStoreNotConfigured
	}
	if attemptID == "" {
		return repository.TaskLogPage{}, errors.New("engine: attempt id is required")
	}
	page, err := e.stateStore.QueryTaskAttemptLogs(ctx, attemptID, query)
	if err != nil {
		return repository.TaskLogPage{}, fmt.Errorf("engine: query task attempt logs %q: %w", attemptID, err)
	}
	return page, nil
}

// ListWorkflows returns recent workflows in reverse submission order.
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

// GetStatus builds the public workflow status view from persisted state.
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

func (e *Engine) getWorkflowTask(ctx context.Context, workflowID, taskID string) (repository.WorkflowTask, error) {
	tasks, err := e.stateStore.GetWorkflowTasks(ctx, workflowID)
	if err != nil {
		return repository.WorkflowTask{}, err
	}
	for _, task := range tasks {
		if task.TaskID == taskID {
			return task, nil
		}
	}
	return repository.WorkflowTask{}, repository.ErrTaskNotFound
}
