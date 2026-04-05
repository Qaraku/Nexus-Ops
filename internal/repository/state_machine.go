package repository

import (
	"fmt"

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
		return to == types.WorkflowCompleted || to == types.WorkflowFailed || to == types.WorkflowCancelled
	case types.WorkflowCompleted, types.WorkflowFailed, types.WorkflowCancelled:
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
	case types.TaskIdle:
		return to == types.TaskRunning || to == types.TaskErrored
	case types.TaskRunning:
		return to == types.TaskFinished || to == types.TaskErrored
	case types.TaskFinished, types.TaskErrored:
		return false
	default:
		return false
	}
}

// ValidateTaskStatusTransition 对任务状态迁移进行校验。
func ValidateTaskStatusTransition(from, to types.TaskStatus) error {
	if CanTransitionTaskStatus(from, to) {
		return nil
	}
	return fmt.Errorf("repository: invalid task status transition %q -> %q", from, to)
}
