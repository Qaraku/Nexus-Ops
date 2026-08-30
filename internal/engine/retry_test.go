package engine

import (
	"testing"
	"time"

	"github.com/nexus-ops/nexus-ops/internal/config"
	"github.com/nexus-ops/nexus-ops/internal/orchestrator"
	"github.com/nexus-ops/nexus-ops/internal/repository"
	"github.com/nexus-ops/nexus-ops/internal/repository/inmemory"
	"github.com/nexus-ops/nexus-ops/pkg/types"
)

func TestRetryDelayBoundedAndDeterministicJitter(t *testing.T) {
	policy := &types.RetryPolicy{InitialBackoff: 10 * time.Millisecond, MaxBackoff: 25 * time.Millisecond, Multiplier: 2, Jitter: 0.5}
	cases := []struct {
		attempt uint32
		random  float64
		want    time.Duration
	}{
		{attempt: 1, random: 0, want: 5 * time.Millisecond},
		{attempt: 2, random: 0.5, want: 20 * time.Millisecond},
		{attempt: 3, random: 1, want: 25 * time.Millisecond},
	}
	for _, tc := range cases {
		got, err := retryDelay(policy, tc.attempt, tc.random)
		if err != nil || got != tc.want {
			t.Fatalf("retryDelay(%d, %v) = %s, %v; want %s", tc.attempt, tc.random, got, err, tc.want)
		}
	}
}

func TestRetryPlanUsesInjectedClockAndRandom(t *testing.T) {
	now := time.Date(2026, 7, 21, 12, 0, 0, 0, time.UTC)
	eng := NewWithStore(config.OrchestratorConfig{MaxConcurrentTasks: 1, WorkflowTimeout: time.Hour, TaskTimeout: time.Minute}, nil, inmemory.New(),
		WithClock(func() time.Time { return now }), WithRetryRandom(func() float64 { return 0 }))
	policy := &types.RetryPolicy{MaxAttempts: 2, InitialBackoff: 10 * time.Second, MaxBackoff: time.Minute, Multiplier: 2, Jitter: 0.5, RetryOn: []types.TaskFailureKind{types.TaskFailureExitNonZero}, RetryExitCodes: []int{7}}
	plan, delay, ok, err := eng.retryPlanFor(orchestrator.TaskDef{ID: "task", Retry: policy}, repository.TaskAttempt{AttemptNumber: 1}, types.TaskResult{FailureKind: types.TaskFailureExitNonZero, ExitCode: intPtr(7)}, nil)
	if err != nil || !ok || delay != 5*time.Second || !plan.nextRunAt.Equal(now.Add(5*time.Second)) {
		t.Fatalf("retry plan = %+v delay=%s ok=%v err=%v", plan, delay, ok, err)
	}
}

func TestRetryAllowedRequiresExplicitlyConfiguredAbandonedFailure(t *testing.T) {
	policy := &types.RetryPolicy{MaxAttempts: 3, RetryOn: []types.TaskFailureKind{types.TaskFailureExitNonZero}, RetryExitCodes: []int{7}}
	attempt := repository.TaskAttempt{AttemptNumber: 1}
	for _, kind := range []types.TaskFailureKind{
		types.TaskFailureCancelled,
		types.TaskFailureLost,
		types.TaskFailureStatePersistence,
	} {
		if retryAllowed(policy, attempt, types.TaskResult{FailureKind: kind}) {
			t.Fatalf("%s must never be retried", kind)
		}
	}
	if retryAllowed(policy, attempt, types.TaskResult{FailureKind: types.TaskFailureAbandoned}) {
		t.Fatal("ABANDONED must require explicit retry_on configuration")
	}
	abandonedPolicy := &types.RetryPolicy{MaxAttempts: 3, RetryOn: []types.TaskFailureKind{types.TaskFailureAbandoned}}
	if !retryAllowed(abandonedPolicy, attempt, types.TaskResult{FailureKind: types.TaskFailureAbandoned}) {
		t.Fatal("explicitly configured ABANDONED should be retried")
	}
	if retryAllowed(policy, attempt, types.TaskResult{FailureKind: types.TaskFailureExitNonZero, ExitCode: intPtr(8)}) {
		t.Fatal("unconfigured exit code must not be retried")
	}
	if !retryAllowed(policy, attempt, types.TaskResult{FailureKind: types.TaskFailureExitNonZero, ExitCode: intPtr(7)}) {
		t.Fatal("configured exit code should be retried")
	}
}

func intPtr(value int) *int { return &value }
