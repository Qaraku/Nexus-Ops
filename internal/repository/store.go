package repository

import "context"

// TxStore 约束事务内允许执行的写操作。
// 通过将事务能力显式化，避免在业务层泄漏具体数据库实现。
type TxStore interface {
	// SaveWorkflow 保存新的工作流主记录。
	// 与 CreateWorkflow 语义一致，保留该命名用于业务侧可读性。
	SaveWorkflow(ctx context.Context, workflow Workflow) error
	// CreateWorkflow 保留为兼容别名，后续可逐步迁移到 SaveWorkflow。
	CreateWorkflow(ctx context.Context, workflow Workflow) error
	// TransitionWorkflowStatus 按状态机规则推进工作流状态。
	// 实现需校验版本号，避免并发写导致状态覆盖。
	TransitionWorkflowStatus(ctx context.Context, transition WorkflowStatusTransition) (Workflow, error)
	// UpsertTask 创建或更新任务记录，覆盖任务执行过程中的可变字段。
	UpsertTask(ctx context.Context, task WorkflowTask) error
	// SaveWorkflowDefinition 保存已校验的工作流定义快照及其任务依赖。
	SaveWorkflowDefinition(ctx context.Context, definition WorkflowDefinition) error
	// TransitionTaskStatus 按状态机规则推进任务状态。
	// 实现需校验版本号，避免并发写导致状态覆盖。
	TransitionTaskStatus(ctx context.Context, transition TaskStatusTransition) (WorkflowTask, error)
	// CreateTaskAttempt 创建一条新的任务执行事实。实现必须拒绝同一任务的并发活动 attempt。
	CreateTaskAttempt(ctx context.Context, attempt TaskAttempt) error
	// TransitionTaskAttempt 按状态机规则推进一次任务执行，并校验版本与所属 Engine。
	TransitionTaskAttempt(ctx context.Context, transition TaskAttemptTransition) (TaskAttempt, error)
	// AppendTaskLog 追加任务日志，按写入顺序保留历史记录。
	AppendTaskLog(ctx context.Context, log TaskLog) error
}

// Store 是引擎状态持久化的核心抽象。
// 所有方法均需满足线程安全，且可被 Mock 以支撑单元测试。
type Store interface {
	TxStore

	// Ping 用于健康检查与启动时探测。
	Ping(ctx context.Context) error
	// Close 释放底层连接池或资源。
	Close() error

	// RunInTx 在单个数据库事务中执行闭包。
	// 实现应保证闭包返回 error 时回滚，返回 nil 时提交。
	RunInTx(ctx context.Context, fn func(ctx context.Context, tx TxStore) error) error

	// GetWorkflow 返回工作流当前状态快照。
	GetWorkflow(ctx context.Context, workflowID string) (Workflow, error)
	// GetWorkflowTasks 返回工作流下的任务状态列表。
	GetWorkflowTasks(ctx context.Context, workflowID string) ([]WorkflowTask, error)
	// GetWorkflowDefinition 返回用于恢复 DAG 的不可变定义快照。
	GetWorkflowDefinition(ctx context.Context, workflowID string) (WorkflowDefinition, error)
	// GetWorkflowSnapshot 返回工作流及其任务快照，供查询接口聚合使用。
	GetWorkflowSnapshot(ctx context.Context, workflowID string) (WorkflowSnapshot, error)
	// ListWorkflows 返回最近的工作流列表（按提交时间倒序）。
	// limit <= 0 时由实现层应用默认上限。
	ListWorkflows(ctx context.Context, limit int) ([]Workflow, error)
	// ListRecoverableWorkflows 返回所有仍处于 PENDING 或 RUNNING 的工作流，不施加分页截断。
	ListRecoverableWorkflows(ctx context.Context) ([]Workflow, error)

	// GetTaskAttempt 返回单条 attempt。
	GetTaskAttempt(ctx context.Context, attemptID string) (TaskAttempt, error)
	// ListTaskAttempts 返回指定任务的全部 attempt，按 attempt_number 升序排列。
	ListTaskAttempts(ctx context.Context, workflowID, taskID string) ([]TaskAttempt, error)
	// ListActiveTaskAttempts 返回一个工作流中尚未终态的 attempt。
	ListActiveTaskAttempts(ctx context.Context, workflowID string) ([]TaskAttempt, error)

	// ListTaskLogs 查询工作流维度的任务日志，按时间升序返回。
	// limit <= 0 时由实现层应用默认上限，防止无限制扫描。
	ListTaskLogs(ctx context.Context, workflowID string, limit int) ([]TaskLog, error)
	// ListTaskAttemptLogs 保留旧的 head-first 查询语义，供现有内部调用兼容使用。
	ListTaskAttemptLogs(ctx context.Context, attemptID string, limit int) ([]TaskLog, error)
	// QueryTaskAttemptLogs 按稳定的 (occurred_at, id) 顺序分页查询一次 attempt。
	// backward 用于从日志尾部向前排障；forward 用于从日志头部向后浏览。
	QueryTaskAttemptLogs(ctx context.Context, attemptID string, query TaskLogQuery) (TaskLogPage, error)
}
