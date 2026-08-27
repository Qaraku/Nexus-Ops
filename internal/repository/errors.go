package repository

import "errors"

var (
	// ErrWorkflowNotFound 表示未查询到指定工作流。
	ErrWorkflowNotFound = errors.New("repository: workflow not found")
	// ErrTaskNotFound 表示未查询到指定任务。
	ErrTaskNotFound = errors.New("repository: task not found")
	// ErrVersionConflict 表示乐观锁版本不一致，需要上层进行重试或终止。
	ErrVersionConflict = errors.New("repository: version conflict")
	// ErrWorkflowDefinitionNotFound 表示工作流缺少用于恢复的定义快照。
	ErrWorkflowDefinitionNotFound = errors.New("repository: workflow definition not found")
	// ErrTaskAttemptNotFound 表示未查询到指定任务执行事实。
	ErrTaskAttemptNotFound = errors.New("repository: task attempt not found")
	// ErrActiveTaskAttempt 表示同一任务已有 LAUNCH_PENDING 或 RUNNING attempt。
	ErrActiveTaskAttempt = errors.New("repository: active task attempt exists")
	// ErrTaskAttemptOwnerMismatch 表示非所属 Engine 试图更新 attempt。
	ErrTaskAttemptOwnerMismatch = errors.New("repository: task attempt engine owner mismatch")
)
