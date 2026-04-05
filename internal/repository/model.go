package repository

import (
	"time"

	"github.com/nexus-ops/nexus-ops/pkg/types"
)

// Workflow 是工作流在持久化层的聚合根快照。
// Version 字段用于乐观锁，防止并发更新互相覆盖。
type Workflow struct {
	WorkflowID  string
	Status      types.WorkflowStatus
	Error       string
	Version     uint64
	SubmittedAt time.Time
	StartedAt   *time.Time
	FinishedAt  *time.Time
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

// WorkflowTask 是任务状态快照。
// 一个 workflow_id + task_id 对应一条最新状态记录。
type WorkflowTask struct {
	WorkflowID  string
	TaskID      string
	Status      types.TaskStatus
	CurrentStep string
	Output      string
	Error       string
	Version     uint64
	StartedAt   *time.Time
	FinishedAt  *time.Time
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

// TaskLog 表示任务执行过程中的事件日志明细。
// 日志表采用追加写模型，便于审计与回溯。
type TaskLog struct {
	ID         uint64
	WorkflowID string
	TaskID     string
	Step       string
	Content    string
	ToolCall   string
	OccurredAt time.Time
	CreatedAt  time.Time
}

// WorkflowSnapshot 组合工作流主状态与任务列表，供状态查询接口使用。
type WorkflowSnapshot struct {
	Workflow Workflow
	Tasks    []WorkflowTask
}

// WorkflowStatusTransition 定义一次带乐观锁检查的状态迁移。
type WorkflowStatusTransition struct {
	WorkflowID      string
	ExpectedVersion uint64
	ToStatus        types.WorkflowStatus
	Error           string
	StartedAt       *time.Time
	FinishedAt      *time.Time
	UpdatedAt       time.Time
}

// TaskStatusTransition 定义任务状态迁移。
type TaskStatusTransition struct {
	WorkflowID      string
	TaskID          string
	ExpectedVersion uint64
	ToStatus        types.TaskStatus
	CurrentStep     string
	Output          string
	Error           string
	StartedAt       *time.Time
	FinishedAt      *time.Time
	UpdatedAt       time.Time
}
