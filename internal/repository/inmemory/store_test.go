package inmemory

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nexus-ops/nexus-ops/internal/repository"
	"github.com/nexus-ops/nexus-ops/pkg/types"
)

func TestRunInTxConflictOnConcurrentWrite(t *testing.T) {
	t.Parallel()

	store := New()
	ctx := context.Background()
	now := time.Now().UTC()

	if err := store.SaveWorkflow(ctx, repository.Workflow{
		WorkflowID:  "wf-1",
		Status:      types.WorkflowPending,
		Version:     1,
		SubmittedAt: now,
		CreatedAt:   now,
		UpdatedAt:   now,
	}); err != nil {
		t.Fatalf("SaveWorkflow() error: %v", err)
	}

	entered := make(chan struct{})
	allowCommit := make(chan struct{})
	txDone := make(chan error, 1)

	go func() {
		txDone <- store.RunInTx(ctx, func(txCtx context.Context, tx repository.TxStore) error {
			if _, err := tx.TransitionWorkflowStatus(txCtx, repository.WorkflowStatusTransition{
				WorkflowID:      "wf-1",
				ExpectedVersion: 1,
				ToStatus:        types.WorkflowRunning,
			}); err != nil {
				return err
			}

			close(entered)
			<-allowCommit
			return nil
		})
	}()

	<-entered

	if _, err := store.TransitionWorkflowStatus(ctx, repository.WorkflowStatusTransition{
		WorkflowID:      "wf-1",
		ExpectedVersion: 1,
		ToStatus:        types.WorkflowFailed,
		Error:           "concurrent writer",
	}); err != nil {
		t.Fatalf("TransitionWorkflowStatus() error: %v", err)
	}

	close(allowCommit)

	if err := <-txDone; !errors.Is(err, repository.ErrVersionConflict) {
		t.Fatalf("RunInTx() error = %v, want %v", err, repository.ErrVersionConflict)
	}

	workflow, err := store.GetWorkflow(ctx, "wf-1")
	if err != nil {
		t.Fatalf("GetWorkflow() error: %v", err)
	}
	if workflow.Status != types.WorkflowFailed {
		t.Fatalf("workflow status = %s, want %s", workflow.Status, types.WorkflowFailed)
	}
	if workflow.Version != 2 {
		t.Fatalf("workflow version = %d, want 2", workflow.Version)
	}
}

func TestRunInTxCommitWithoutConflict(t *testing.T) {
	t.Parallel()

	store := New()
	ctx := context.Background()
	now := time.Now().UTC()

	if err := store.SaveWorkflow(ctx, repository.Workflow{
		WorkflowID:  "wf-2",
		Status:      types.WorkflowPending,
		Version:     1,
		SubmittedAt: now,
		CreatedAt:   now,
		UpdatedAt:   now,
	}); err != nil {
		t.Fatalf("SaveWorkflow() error: %v", err)
	}

	err := store.RunInTx(ctx, func(txCtx context.Context, tx repository.TxStore) error {
		_, err := tx.TransitionWorkflowStatus(txCtx, repository.WorkflowStatusTransition{
			WorkflowID:      "wf-2",
			ExpectedVersion: 1,
			ToStatus:        types.WorkflowRunning,
		})
		return err
	})
	if err != nil {
		t.Fatalf("RunInTx() error: %v", err)
	}

	workflow, err := store.GetWorkflow(ctx, "wf-2")
	if err != nil {
		t.Fatalf("GetWorkflow() error: %v", err)
	}
	if workflow.Status != types.WorkflowRunning {
		t.Fatalf("workflow status = %s, want %s", workflow.Status, types.WorkflowRunning)
	}
	if workflow.Version != 2 {
		t.Fatalf("workflow version = %d, want 2", workflow.Version)
	}
}

func TestAppendTaskLogReturnsWorkflowNotFound(t *testing.T) {
	t.Parallel()

	store := New()

	err := store.AppendTaskLog(context.Background(), repository.TaskLog{
		WorkflowID: "wf-missing",
		TaskID:     "task-1",
		Content:    "orphan log",
	})
	if !errors.Is(err, repository.ErrWorkflowNotFound) {
		t.Fatalf("AppendTaskLog() error = %v, want %v", err, repository.ErrWorkflowNotFound)
	}
}

func TestAppendTaskLogReturnsTaskNotFound(t *testing.T) {
	t.Parallel()

	store := New()
	ctx := context.Background()

	if err := store.SaveWorkflow(ctx, repository.Workflow{WorkflowID: "wf-log"}); err != nil {
		t.Fatalf("SaveWorkflow() error: %v", err)
	}
	if err := store.UpsertTask(ctx, repository.WorkflowTask{WorkflowID: "wf-log", TaskID: "task-exists"}); err != nil {
		t.Fatalf("UpsertTask() error: %v", err)
	}

	err := store.AppendTaskLog(ctx, repository.TaskLog{
		WorkflowID: "wf-log",
		TaskID:     "task-missing",
		Content:    "orphan log",
	})
	if !errors.Is(err, repository.ErrTaskNotFound) {
		t.Fatalf("AppendTaskLog() error = %v, want %v", err, repository.ErrTaskNotFound)
	}
}

func TestTransitionStatusUpdatedAtStoredAsUTC(t *testing.T) {
	t.Parallel()

	store := New()
	ctx := context.Background()

	if err := store.SaveWorkflow(ctx, repository.Workflow{WorkflowID: "wf-utc"}); err != nil {
		t.Fatalf("SaveWorkflow() error: %v", err)
	}
	if err := store.UpsertTask(ctx, repository.WorkflowTask{WorkflowID: "wf-utc", TaskID: "task-utc"}); err != nil {
		t.Fatalf("UpsertTask() error: %v", err)
	}

	loc := time.FixedZone("UTC+8", 8*60*60)
	workflowUpdatedAt := time.Date(2026, 4, 9, 10, 11, 12, 0, loc)
	updatedWorkflow, err := store.TransitionWorkflowStatus(ctx, repository.WorkflowStatusTransition{
		WorkflowID:      "wf-utc",
		ExpectedVersion: 1,
		ToStatus:        types.WorkflowRunning,
		UpdatedAt:       workflowUpdatedAt,
	})
	if err != nil {
		t.Fatalf("TransitionWorkflowStatus() error: %v", err)
	}
	if !updatedWorkflow.UpdatedAt.Equal(workflowUpdatedAt.UTC()) {
		t.Fatalf("workflow UpdatedAt = %v, want %v", updatedWorkflow.UpdatedAt, workflowUpdatedAt.UTC())
	}
	if updatedWorkflow.UpdatedAt.Location() != time.UTC {
		t.Fatalf("workflow UpdatedAt location = %v, want %v", updatedWorkflow.UpdatedAt.Location(), time.UTC)
	}

	workflow, err := store.GetWorkflow(ctx, "wf-utc")
	if err != nil {
		t.Fatalf("GetWorkflow() error: %v", err)
	}
	if !workflow.UpdatedAt.Equal(workflowUpdatedAt.UTC()) {
		t.Fatalf("stored workflow UpdatedAt = %v, want %v", workflow.UpdatedAt, workflowUpdatedAt.UTC())
	}
	if workflow.UpdatedAt.Location() != time.UTC {
		t.Fatalf("stored workflow UpdatedAt location = %v, want %v", workflow.UpdatedAt.Location(), time.UTC)
	}

	taskUpdatedAt := time.Date(2026, 4, 9, 15, 16, 17, 0, loc)
	updatedTask, err := store.TransitionTaskStatus(ctx, repository.TaskStatusTransition{
		WorkflowID:      "wf-utc",
		TaskID:          "task-utc",
		ExpectedVersion: 1,
		ToStatus:        types.TaskRunning,
		UpdatedAt:       taskUpdatedAt,
	})
	if err != nil {
		t.Fatalf("TransitionTaskStatus() error: %v", err)
	}
	if !updatedTask.UpdatedAt.Equal(taskUpdatedAt.UTC()) {
		t.Fatalf("task UpdatedAt = %v, want %v", updatedTask.UpdatedAt, taskUpdatedAt.UTC())
	}
	if updatedTask.UpdatedAt.Location() != time.UTC {
		t.Fatalf("task UpdatedAt location = %v, want %v", updatedTask.UpdatedAt.Location(), time.UTC)
	}

	tasks, err := store.GetWorkflowTasks(ctx, "wf-utc")
	if err != nil {
		t.Fatalf("GetWorkflowTasks() error: %v", err)
	}
	if len(tasks) != 1 {
		t.Fatalf("len(tasks) = %d, want 1", len(tasks))
	}
	if !tasks[0].UpdatedAt.Equal(taskUpdatedAt.UTC()) {
		t.Fatalf("stored task UpdatedAt = %v, want %v", tasks[0].UpdatedAt, taskUpdatedAt.UTC())
	}
	if tasks[0].UpdatedAt.Location() != time.UTC {
		t.Fatalf("stored task UpdatedAt location = %v, want %v", tasks[0].UpdatedAt.Location(), time.UTC)
	}
}

func TestListWorkflowsRecentFirst(t *testing.T) {
	t.Parallel()

	store := New()
	ctx := context.Background()

	base := time.Date(2026, 4, 12, 10, 0, 0, 0, time.UTC)
	inputs := []repository.Workflow{
		{WorkflowID: "wf-1", Status: types.WorkflowPending, Version: 1, SubmittedAt: base.Add(-2 * time.Minute), CreatedAt: base.Add(-2 * time.Minute), UpdatedAt: base.Add(-2 * time.Minute)},
		{WorkflowID: "wf-2", Status: types.WorkflowRunning, Version: 1, SubmittedAt: base.Add(-1 * time.Minute), CreatedAt: base.Add(-1 * time.Minute), UpdatedAt: base.Add(-1 * time.Minute)},
		{WorkflowID: "wf-3", Status: types.WorkflowCompleted, Version: 1, SubmittedAt: base, CreatedAt: base, UpdatedAt: base},
	}

	for _, wf := range inputs {
		if err := store.SaveWorkflow(ctx, wf); err != nil {
			t.Fatalf("SaveWorkflow(%s) error: %v", wf.WorkflowID, err)
		}
	}

	workflows, err := store.ListWorkflows(ctx, 2)
	if err != nil {
		t.Fatalf("ListWorkflows() error: %v", err)
	}
	if len(workflows) != 2 {
		t.Fatalf("len(workflows) = %d, want 2", len(workflows))
	}
	if workflows[0].WorkflowID != "wf-3" || workflows[1].WorkflowID != "wf-2" {
		t.Fatalf("unexpected order: got [%s, %s], want [wf-3, wf-2]", workflows[0].WorkflowID, workflows[1].WorkflowID)
	}
}
