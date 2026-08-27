package repository

import (
	"testing"
	"time"

	"github.com/nexus-ops/nexus-ops/pkg/types"
)

func TestCanTransitionWorkflowStatus(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		from types.WorkflowStatus
		to   types.WorkflowStatus
		want bool
	}{
		{name: "pending to running", from: types.WorkflowPending, to: types.WorkflowRunning, want: true},
		{name: "pending to failed", from: types.WorkflowPending, to: types.WorkflowFailed, want: true},
		{name: "running to completed", from: types.WorkflowRunning, to: types.WorkflowSucceeded, want: true},
		{name: "running to cancelled", from: types.WorkflowRunning, to: types.WorkflowCancelled, want: true},
		{name: "completed to running", from: types.WorkflowSucceeded, to: types.WorkflowRunning, want: false},
		{name: "failed to completed", from: types.WorkflowFailed, to: types.WorkflowSucceeded, want: false},
		{name: "cancelled to running", from: types.WorkflowCancelled, to: types.WorkflowRunning, want: false},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := CanTransitionWorkflowStatus(tc.from, tc.to); got != tc.want {
				t.Fatalf("CanTransitionWorkflowStatus(%q,%q)=%v, want %v", tc.from, tc.to, got, tc.want)
			}
		})
	}
}

func TestValidateTaskRetryFields(t *testing.T) {
	next := time.Now().Add(time.Second)
	if err := ValidateTaskRetryFields(types.TaskWaitingRetry, &next, 2, types.TaskFailureExitNonZero, time.Second); err != nil {
		t.Fatalf("valid WAITING_RETRY rejected: %v", err)
	}
	if err := ValidateTaskRetryFields(types.TaskWaitingRetry, nil, 2, types.TaskFailureExitNonZero, time.Second); err == nil {
		t.Fatal("WAITING_RETRY without next_run_at accepted")
	}
	if err := ValidateTaskRetryFields(types.TaskFailed, &next, 2, types.TaskFailureExitNonZero, time.Second); err == nil {
		t.Fatal("terminal task retaining retry plan accepted")
	}
}

func TestValidateWorkflowStatusTransition(t *testing.T) {
	t.Parallel()

	if err := ValidateWorkflowStatusTransition(types.WorkflowRunning, types.WorkflowSucceeded); err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}

	if err := ValidateWorkflowStatusTransition(types.WorkflowSucceeded, types.WorkflowRunning); err == nil {
		t.Fatal("expected error for invalid transition")
	}
}

func TestCanTransitionTaskStatus(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		from types.TaskStatus
		to   types.TaskStatus
		want bool
	}{
		{name: "idle to running", from: types.TaskPending, to: types.TaskRunning, want: true},
		{name: "running to finished", from: types.TaskRunning, to: types.TaskSucceeded, want: true},
		{name: "running to errored", from: types.TaskRunning, to: types.TaskFailed, want: true},
		{name: "finished to running", from: types.TaskSucceeded, to: types.TaskRunning, want: false},
		{name: "errored to finished", from: types.TaskFailed, to: types.TaskSucceeded, want: false},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := CanTransitionTaskStatus(tc.from, tc.to); got != tc.want {
				t.Fatalf("CanTransitionTaskStatus(%q,%q)=%v, want %v", tc.from, tc.to, got, tc.want)
			}
		})
	}
}

func TestValidateTaskStatusTransition(t *testing.T) {
	t.Parallel()

	if err := ValidateTaskStatusTransition(types.TaskPending, types.TaskRunning); err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}

	if err := ValidateTaskStatusTransition(types.TaskSucceeded, types.TaskRunning); err == nil {
		t.Fatal("expected error for invalid transition")
	}
}
