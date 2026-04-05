package repository

import "errors"

var (
	// ErrWorkflowNotFound 表示未查询到指定工作流。
	ErrWorkflowNotFound = errors.New("repository: workflow not found")
	// ErrTaskNotFound 表示未查询到指定任务。
	ErrTaskNotFound = errors.New("repository: task not found")
	// ErrVersionConflict 表示乐观锁版本不一致，需要上层进行重试或终止。
	ErrVersionConflict = errors.New("repository: version conflict")
)
