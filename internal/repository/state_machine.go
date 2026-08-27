package repository

import (
	"fmt"
	"time"

	"github.com/nexus-ops/nexus-ops/pkg/types"
)

// CanTransitionWorkflowStatus 判断工作流状态迁移是否合法。
// 该规则用于持久化层和业务层双重兜底，避免脏状态写入数据库。
func CanTransitionWorkflowStatus(from, to types.WorkflowStatus) bool {
	if from == to {
		return true
	}

	switch from {
	case types.WorkflowPending:
		return to == types.WorkflowRunning || to == types.WorkflowFailed || to == types.WorkflowCancelled
	case types.WorkflowRunning:
		return to == types.WorkflowSucceeded || to == types.WorkflowFailed || to == types.WorkflowCancelled
	case types.WorkflowSucceeded, types.WorkflowFailed, types.WorkflowCancelled:
		return false
	default:
		return false
	}
}

// ValidateWorkflowStatusTransition 对工作流状态迁移进行校验。
func ValidateWorkflowStatusTransition(from, to types.WorkflowStatus) error {
	if CanTransitionWorkflowStatus(from, to) {
		return nil
	}
	return fmt.Errorf("repository: invalid workflow status transition %q -> %q", from, to)
}

// CanTransitionTaskStatus 判断任务状态迁移是否合法。
func CanTransitionTaskStatus(from, to types.TaskStatus) bool {
	if from == to {
		return true
	}

	switch from {
	case types.TaskPending:
		return to == types.TaskRunning || to == types.TaskFailed || to == types.TaskCancelled
	case types.TaskRunning:
		return to == types.TaskSucceeded || to == types.TaskWaitingRetry || to == types.TaskFailed || to == types.TaskCancelled
	case types.TaskWaitingRetry:
		return to == types.TaskRunning || to == types.TaskFailed || to == types.TaskCancelled
	case types.TaskSucceeded, types.TaskFailed, types.TaskCancelled:
		return false
	default:
		return false
	}
}

// CanTransitionTaskAttemptStatus 判断任务 attempt 状态迁移是否合法。
// attempt 只记录一次实际执行，不允许从任何终态回到活动状态或被重跑。
func CanTransitionTaskAttemptStatus(from, to types.TaskAttemptStatus) bool {
	if from == to {
		return true
	}

	switch from {
	case types.TaskAttemptLaunchPending:
		return to == types.TaskAttemptRunning ||
			to == types.TaskAttemptCancelled ||
			to == types.TaskAttemptAbandoned ||
			to == types.TaskAttemptPersistenceFailed
	case types.TaskAttemptRunning:
		return to == types.TaskAttemptSucceeded ||
			to == types.TaskAttemptStartFailed ||
			to == types.TaskAttemptFailed ||
			to == types.TaskAttemptTimedOut ||
			to == types.TaskAttemptCancelled ||
			to == types.TaskAttemptLost ||
			to == types.TaskAttemptPersistenceFailed
	case types.TaskAttemptSucceeded,
		types.TaskAttemptStartFailed,
		types.TaskAttemptFailed,
		types.TaskAttemptTimedOut,
		types.TaskAttemptCancelled,
		types.TaskAttemptLost,
		types.TaskAttemptAbandoned,
		types.TaskAttemptPersistenceFailed:
		return false
	default:
		return false
	}
}

// ValidateTaskAttemptStatusTransition 校验 attempt 状态迁移。
func ValidateTaskAttemptStatusTransition(from, to types.TaskAttemptStatus) error {
	if CanTransitionTaskAttemptStatus(from, to) {
		return nil
	}
	return fmt.Errorf("repository: invalid task attempt status transition %q -> %q", from, to)
}

// IsTerminalTaskAttemptStatus 判断 attempt 是否已经拥有最终解释。
func IsTerminalTaskAttemptStatus(status types.TaskAttemptStatus) bool {
	return status != types.TaskAttemptLaunchPending && status != types.TaskAttemptRunning && status != ""
}

// ValidateTaskStatusTransition 对任务状态迁移进行校验。
func ValidateTaskStatusTransition(from, to types.TaskStatus) error {
	if CanTransitionTaskStatus(from, to) {
		return nil
	}
	return fmt.Errorf("repository: invalid task status transition %q -> %q", from, to)
}

// ValidateTaskRetryFields keeps WAITING_RETRY self-explanatory in every Store
// implementation. A task may not advertise a retry plan without an absolute
// due time and next attempt number; non-wait states must not retain a live plan.
func ValidateTaskRetryFields(status types.TaskStatus, nextRunAt *time.Time, nextAttempt uint32, failureKind types.TaskFailureKind, delay time.Duration) error {
	if status == types.TaskWaitingRetry {
		if nextRunAt == nil || nextRunAt.IsZero() || nextAttempt == 0 || failureKind == types.TaskFailureNone || delay < 0 {
			return fmt.Errorf("repository: WAITING_RETRY requires next_run_at, next attempt number, failure kind and non-negative delay")
		}
		return nil
	}
	if nextRunAt != nil || nextAttempt != 0 || failureKind != types.TaskFailureNone || delay != 0 {
		return fmt.Errorf("repository: non-WAITING_RETRY task transition retains retry plan")
	}
	return nil
}
