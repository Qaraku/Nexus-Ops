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
	// DeadlineAt 是提交时冻结的绝对截止时间，恢复或延迟重试不能重置它。
	DeadlineAt *time.Time
	CreatedAt  time.Time
	UpdatedAt  time.Time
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
	// 下列字段只在 WAITING_RETRY 有效；其他状态必须清除该等待计划。
	NextRunAt         *time.Time
	NextAttemptNumber uint32
	RetryFailureKind  types.TaskFailureKind
	RetryDelay        time.Duration
	CreatedAt         time.Time
	UpdatedAt         time.Time
}

// WorkflowDefinition 是一次提交时冻结的工作流定义快照。
// SourceYAML 保留原始输入以便审计，Tasks 则是解析并校验后的规范化结构；恢复
// 只依赖后者，避免 YAML 格式化或进程内 DAG 对象影响已提交的工作流实例。
type WorkflowDefinition struct {
	WorkflowID     string
	DefinitionHash string
	SourceYAML     []byte
	Tasks          []WorkflowTaskDefinition
	CreatedAt      time.Time
}

// WorkflowTaskDefinition 是恢复 DAG 所需的不可变任务定义。
type WorkflowTaskDefinition struct {
	WorkflowID string
	TaskID     string
	WorkingDir string
	Env        map[string]string
	Script     string
	Timeout    *time.Duration
	DependsOn  []string
	Retry      *types.RetryPolicy
	Executor   types.TaskExecutor
	Image      string
}

// TaskAttempt 是一次实际任务执行的不可变历史事实与最终结果。
// 任务主表只保存当前汇总；同一任务的多次运行必须通过 attempt 区分。
type TaskAttempt struct {
	AttemptID        string
	WorkflowID       string
	TaskID           string
	AttemptNumber    uint32
	Status           types.TaskAttemptStatus
	FailureKind      types.TaskFailureKind
	ErrorSummary     string
	Output           string
	ExitCode         *int
	ExitSignal       string
	EngineInstanceID string
	LogReference     string
	Version          uint64
	CreatedAt        time.Time
	StartedAt        *time.Time
	FinishedAt       *time.Time
	RecoveredAt      *time.Time
	RecoveryReason   string
	UpdatedAt        time.Time
}

// TaskLog 表示任务执行过程中的事件日志明细。
// 日志表采用追加写模型，便于审计与回溯。
type TaskLog struct {
	ID         uint64
	WorkflowID string
	TaskID     string
	AttemptID  string
	Kind       types.ExecutionEventKind
	Content    string
	ToolCall   string
	OccurredAt time.Time
	CreatedAt  time.Time
}

// TaskLogDirection selects logs before or after the cursor.
type TaskLogDirection string

const (
	TaskLogDirectionForward  TaskLogDirection = "forward"
	TaskLogDirectionBackward TaskLogDirection = "backward"
)

// TaskLogCursor marks one exact position in the (OccurredAt, ID) log order.
type TaskLogCursor struct {
	OccurredAt time.Time
	ID         uint64
}

// TaskLogQuery contains the parameters for one bounded log query.
type TaskLogQuery struct {
	Limit     int
	Direction TaskLogDirection
	Cursor    *TaskLogCursor
}

// TaskLogPage contains one result page and the cursor for the next query.
type TaskLogPage struct {
	Logs       []TaskLog
	NextCursor *TaskLogCursor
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
	WorkflowID        string
	TaskID            string
	ExpectedVersion   uint64
	ToStatus          types.TaskStatus
	CurrentStep       string
	Output            string
	Error             string
	StartedAt         *time.Time
	FinishedAt        *time.Time
	NextRunAt         *time.Time
	NextAttemptNumber uint32
	RetryFailureKind  types.TaskFailureKind
	RetryDelay        time.Duration
	UpdatedAt         time.Time
}

// TaskAttemptTransition 定义 attempt 的带版本状态迁移。
type TaskAttemptTransition struct {
	AttemptID                string
	ExpectedVersion          uint64
	ExpectedEngineInstanceID string
	ToStatus                 types.TaskAttemptStatus
	FailureKind              types.TaskFailureKind
	ErrorSummary             string
	Output                   string
	ExitCode                 *int
	ExitSignal               string
	StartedAt                *time.Time
	FinishedAt               *time.Time
	RecoveredAt              *time.Time
	RecoveryReason           string
	UpdatedAt                time.Time
}
