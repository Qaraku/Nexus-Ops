package mysql

import (
	"context"
	"errors"
	"regexp"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"

	"github.com/nexus-ops/nexus-ops/internal/repository"
	"github.com/nexus-ops/nexus-ops/pkg/types"
)

func TestRunInTxRollbackOnError(t *testing.T) {
	t.Parallel()

	store, mock, cleanup := newMockStore(t)
	defer cleanup()

	mock.ExpectBegin()
	mock.ExpectRollback()

	err := store.RunInTx(context.Background(), func(_ context.Context, _ repository.TxStore) error {
		return errors.New("force rollback")
	})
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations not met: %v", err)
	}
}

func TestRunInTxCommitOnSuccess(t *testing.T) {
	t.Parallel()

	store, mock, cleanup := newMockStore(t)
	defer cleanup()

	mock.ExpectBegin()
	mock.ExpectCommit()

	err := store.RunInTx(context.Background(), func(_ context.Context, _ repository.TxStore) error {
		return nil
	})
	if err != nil {
		t.Fatalf("RunInTx() error: %v", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations not met: %v", err)
	}
}

func TestTransitionWorkflowStatusSuccess(t *testing.T) {
	t.Parallel()

	fixedNow := time.Date(2026, 4, 5, 12, 0, 0, 0, time.UTC)
	submittedAt := time.Date(2026, 4, 5, 11, 59, 0, 0, time.UTC)
	createdAt := submittedAt
	updatedAt := submittedAt
	startedAt := fixedNow

	store, mock, cleanup := newMockStore(t, WithNowFunc(func() time.Time { return fixedNow }))
	defer cleanup()

	mock.ExpectQuery(regexp.QuoteMeta(querySelectWorkflowByID)).
		WithArgs("wf-1").
		WillReturnRows(
			sqlmock.NewRows(workflowColumns()).
				AddRow("wf-1", "PENDING", nil, int64(3), submittedAt, nil, nil, nil, createdAt, updatedAt),
		)

	mock.ExpectExec(regexp.QuoteMeta(queryTransitionWorkflowStatus)).
		WithArgs("RUNNING", "", nil, nil, nil, nil, fixedNow, "wf-1", int64(3)).
		WillReturnResult(sqlmock.NewResult(0, 1))

	mock.ExpectQuery(regexp.QuoteMeta(querySelectWorkflowByID)).
		WithArgs("wf-1").
		WillReturnRows(
			sqlmock.NewRows(workflowColumns()).
				AddRow("wf-1", "RUNNING", nil, int64(4), submittedAt, startedAt, nil, nil, createdAt, fixedNow),
		)

	updated, err := store.TransitionWorkflowStatus(context.Background(), repository.WorkflowStatusTransition{
		WorkflowID:      "wf-1",
		ExpectedVersion: 3,
		ToStatus:        types.WorkflowRunning,
	})
	if err != nil {
		t.Fatalf("TransitionWorkflowStatus() error: %v", err)
	}
	if updated.Status != types.WorkflowRunning {
		t.Fatalf("status = %q, want %q", updated.Status, types.WorkflowRunning)
	}
	if updated.Version != 4 {
		t.Fatalf("version = %d, want 4", updated.Version)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations not met: %v", err)
	}
}

func TestTransitionWorkflowStatusVersionConflict(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 4, 5, 12, 0, 0, 0, time.UTC)

	store, mock, cleanup := newMockStore(t, WithNowFunc(func() time.Time { return now }))
	defer cleanup()

	mock.ExpectQuery(regexp.QuoteMeta(querySelectWorkflowByID)).
		WithArgs("wf-1").
		WillReturnRows(
			sqlmock.NewRows(workflowColumns()).
				AddRow("wf-1", "RUNNING", nil, int64(2), now, nil, nil, nil, now, now),
		)

	_, err := store.TransitionWorkflowStatus(context.Background(), repository.WorkflowStatusTransition{
		WorkflowID:      "wf-1",
		ExpectedVersion: 3,
		ToStatus:        types.WorkflowSucceeded,
	})
	if !errors.Is(err, repository.ErrVersionConflict) {
		t.Fatalf("error = %v, want ErrVersionConflict", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations not met: %v", err)
	}
}

func TestListTaskLogsUseDefaultLimit(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 4, 5, 12, 0, 0, 0, time.UTC)

	store, mock, cleanup := newMockStore(t)
	defer cleanup()

	mock.ExpectQuery(regexp.QuoteMeta(queryListTaskLogs)).
		WithArgs("wf-1", defaultTaskLogLimit).
		WillReturnRows(
			sqlmock.NewRows(taskLogColumns()).
				AddRow(int64(1), "wf-1", "task-1", nil, "start", "task started", "shell", now, now),
		)

	logs, err := store.ListTaskLogs(context.Background(), "wf-1", 0)
	if err != nil {
		t.Fatalf("ListTaskLogs() error: %v", err)
	}
	if len(logs) != 1 {
		t.Fatalf("len(logs) = %d, want 1", len(logs))
	}
	if logs[0].TaskID != "task-1" {
		t.Fatalf("task_id = %q, want task-1", logs[0].TaskID)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations not met: %v", err)
	}
}

func TestListWorkflowsUseDefaultLimit(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 4, 5, 12, 0, 0, 0, time.UTC)

	store, mock, cleanup := newMockStore(t)
	defer cleanup()

	mock.ExpectQuery(regexp.QuoteMeta(queryListWorkflows)).
		WithArgs(defaultWorkflowListLimit).
		WillReturnRows(
			sqlmock.NewRows(workflowColumns()).
				AddRow("wf-2", "RUNNING", nil, int64(2), now, nil, nil, nil, now, now).
				AddRow("wf-1", "SUCCEEDED", nil, int64(3), now.Add(-time.Minute), nil, nil, nil, now, now),
		)

	workflows, err := store.ListWorkflows(context.Background(), 0)
	if err != nil {
		t.Fatalf("ListWorkflows() error: %v", err)
	}
	if len(workflows) != 2 {
		t.Fatalf("len(workflows) = %d, want 2", len(workflows))
	}
	if workflows[0].WorkflowID != "wf-2" {
		t.Fatalf("first workflow id = %q, want wf-2", workflows[0].WorkflowID)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations not met: %v", err)
	}
}

func TestTransitionTaskAttemptSuccess(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 7, 21, 12, 0, 0, 0, time.UTC)
	store, mock, cleanup := newMockStore(t, WithNowFunc(func() time.Time { return now }))
	defer cleanup()

	mock.ExpectQuery(regexp.QuoteMeta(querySelectTaskAttemptByID)).
		WithArgs("att-1").
		WillReturnRows(sqlmock.NewRows(taskAttemptColumns()).
			AddRow("att-1", "wf-1", "task-1", 1, "LAUNCH_PENDING", "", nil, nil, nil, nil, "eng-old", "attempt:att-1", 1, now, nil, nil, nil, nil, now))

	mock.ExpectExec(regexp.QuoteMeta(queryTransitionTaskAttempt)).
		WithArgs("RUNNING", "", "", "", nil, "", now, now, nil, nil, nil, nil, "", now, "att-1", 1).
		WillReturnResult(sqlmock.NewResult(0, 1))

	mock.ExpectQuery(regexp.QuoteMeta(querySelectTaskAttemptByID)).
		WithArgs("att-1").
		WillReturnRows(sqlmock.NewRows(taskAttemptColumns()).
			AddRow("att-1", "wf-1", "task-1", 1, "RUNNING", "", nil, nil, nil, nil, "eng-old", "attempt:att-1", 2, now, now, nil, nil, nil, now))

	updated, err := store.TransitionTaskAttempt(context.Background(), repository.TaskAttemptTransition{
		AttemptID:                "att-1",
		ExpectedVersion:          1,
		ExpectedEngineInstanceID: "eng-old",
		ToStatus:                 types.TaskAttemptRunning,
		StartedAt:                &now,
	})
	if err != nil {
		t.Fatalf("TransitionTaskAttempt() error: %v", err)
	}
	if updated.Status != types.TaskAttemptRunning || updated.Version != 2 || updated.StartedAt == nil {
		t.Fatalf("updated attempt = %+v", updated)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations not met: %v", err)
	}
}

func newMockStore(t *testing.T, opts ...Option) (*Store, sqlmock.Sqlmock, func()) {
	t.Helper()

	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error: %v", err)
	}

	store, err := New(db, opts...)
	if err != nil {
		t.Fatalf("New() error: %v", err)
	}

	cleanup := func() {
		_ = store.Close()
	}

	return store, mock, cleanup
}

func workflowColumns() []string {
	return []string{
		"workflow_id",
		"status",
		"error_message",
		"version",
		"submitted_at",
		"started_at",
		"finished_at",
		"deadline_at",
		"created_at",
		"updated_at",
	}
}

func taskLogColumns() []string {
	return []string{
		"id",
		"workflow_id",
		"task_id",
		"attempt_id",
		"step",
		"content",
		"tool_call",
		"occurred_at",
		"created_at",
	}
}

func taskAttemptColumns() []string {
	return []string{
		"attempt_id",
		"workflow_id",
		"task_id",
		"attempt_number",
		"status",
		"failure_kind",
		"error_summary",
		"output",
		"exit_code",
		"exit_signal",
		"engine_instance_id",
		"log_reference",
		"version",
		"created_at",
		"started_at",
		"finished_at",
		"recovered_at",
		"recovery_reason",
		"updated_at",
	}
}
