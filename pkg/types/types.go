// Package types defines shared data structures used across multiple
// packages in the Nexus-Ops engine. These are the public contracts
// that cross package boundaries.
package types

import "time"

// TaskExecutor identifies the process backend selected for a task attempt.
// The value is frozen with the submitted workflow definition so recovery does
// not silently change an unfinished workflow from a container to the host.
type TaskExecutor string

const (
	TaskExecutorLocal  TaskExecutor = "local"
	TaskExecutorDocker TaskExecutor = "docker"
)

// WorkflowStatus represents the lifecycle state of a workflow execution.
type WorkflowStatus string

const (
	WorkflowPending   WorkflowStatus = "PENDING"
	WorkflowRunning   WorkflowStatus = "RUNNING"
	WorkflowSucceeded WorkflowStatus = "SUCCEEDED"
	WorkflowFailed    WorkflowStatus = "FAILED"
	WorkflowCancelled WorkflowStatus = "CANCELLED"
)

// TaskStatus represents the lifecycle state of an individual task execution.
// It is intentionally coarse-grained and is mainly useful for UI/status views.
type TaskStatus string

const (
	TaskPending      TaskStatus = "PENDING"
	TaskRunning      TaskStatus = "RUNNING"
	TaskWaitingRetry TaskStatus = "WAITING_RETRY"
	TaskSucceeded    TaskStatus = "SUCCEEDED"
	TaskFailed       TaskStatus = "FAILED"
	TaskCancelled    TaskStatus = "CANCELLED"
)

// TaskAttemptStatus 表示一次实际任务执行的生命周期。
// LAUNCH_PENDING 表示执行事实已落库、但执行器尚未获准启动进程；RUNNING 之后的
// 状态均为终态。任务主表只保存最新汇总状态，历史以 attempt 为准。
type TaskAttemptStatus string

const (
	TaskAttemptLaunchPending     TaskAttemptStatus = "LAUNCH_PENDING"
	TaskAttemptRunning           TaskAttemptStatus = "RUNNING"
	TaskAttemptSucceeded         TaskAttemptStatus = "SUCCEEDED"
	TaskAttemptStartFailed       TaskAttemptStatus = "START_FAILED"
	TaskAttemptFailed            TaskAttemptStatus = "FAILED"
	TaskAttemptTimedOut          TaskAttemptStatus = "TIMED_OUT"
	TaskAttemptCancelled         TaskAttemptStatus = "CANCELLED"
	TaskAttemptLost              TaskAttemptStatus = "LOST"
	TaskAttemptAbandoned         TaskAttemptStatus = "ABANDONED"
	TaskAttemptPersistenceFailed TaskAttemptStatus = "PERSISTENCE_FAILED"
)

// TaskFailureKind 对失败原因做结构化分类，避免把启动失败、退出码、超时和
// 服务崩溃压缩到同一段错误文本中。
type TaskFailureKind string

const (
	TaskFailureNone             TaskFailureKind = ""
	TaskFailureStart            TaskFailureKind = "START_FAILURE"
	TaskFailureExitNonZero      TaskFailureKind = "EXIT_NON_ZERO"
	TaskFailureTimeout          TaskFailureKind = "TIMEOUT"
	TaskFailureCancelled        TaskFailureKind = "CANCELLED"
	TaskFailureLost             TaskFailureKind = "LOST"
	TaskFailureAbandoned        TaskFailureKind = "ABANDONED"
	TaskFailureStatePersistence TaskFailureKind = "STATE_PERSISTENCE_FAILURE"
	TaskFailureExecution        TaskFailureKind = "EXECUTION_FAILURE"
)

// RetryPolicy 是任务作者显式声明的重试策略。MaxAttempts 包含首次执行；
// 未配置 RetryPolicy 时，系统不会自动重试。
type RetryPolicy struct {
	MaxAttempts    uint32            `yaml:"max_attempts,omitempty" json:"max_attempts"`
	InitialBackoff time.Duration     `yaml:"initial_backoff,omitempty" json:"initial_backoff"`
	MaxBackoff     time.Duration     `yaml:"max_backoff,omitempty" json:"max_backoff"`
	Multiplier     float64           `yaml:"multiplier,omitempty" json:"multiplier"`
	Jitter         float64           `yaml:"jitter,omitempty" json:"jitter"`
	RetryOn        []TaskFailureKind `yaml:"retry_on,omitempty" json:"retry_on"`
	RetryExitCodes []int             `yaml:"retry_exit_codes,omitempty" json:"retry_exit_codes"`
}

// ExecutionEventKind identifies what an execution event represents.
type ExecutionEventKind string

const (
	ExecutionEventKindStart        ExecutionEventKind = "start"
	ExecutionEventKindStdout       ExecutionEventKind = "stdout"
	ExecutionEventKindStderr       ExecutionEventKind = "stderr"
	ExecutionEventKindError        ExecutionEventKind = "error"
	ExecutionEventKindFinish       ExecutionEventKind = "finish"
	ExecutionEventKindTool         ExecutionEventKind = "tool"
	ExecutionEventKindLogTruncated ExecutionEventKind = "log_truncated"
)

// ExecutionEvent represents a real-time progress signal emitted while a task
// is executing. It is streamed to WebSocket and gRPC clients.
type ExecutionEvent struct {
	TaskID    string             `json:"task_id"`
	AttemptID string             `json:"attempt_id,omitempty"`
	Kind      ExecutionEventKind `json:"kind"`                // Event kind such as start, stdout, stderr, error, or finish.
	Content   string             `json:"content"`             // Human-readable event message
	ToolCall  string             `json:"tool_call,omitempty"` // Tool name invoked (if kind == "tool")
	Timestamp time.Time          `json:"timestamp"`
}

// TaskResult holds the final output of a task execution.
type TaskResult struct {
	ExecutorID  string          `json:"executor_id"`
	TaskID      string          `json:"task_id"`
	Success     bool            `json:"success"`
	Output      string          `json:"output"`
	Error       string          `json:"error,omitempty"`
	Duration    time.Duration   `json:"duration"`
	ExitCode    *int            `json:"exit_code,omitempty"`
	ExitSignal  string          `json:"exit_signal,omitempty"`
	FailureKind TaskFailureKind `json:"failure_kind,omitempty"`
	StartedAt   *time.Time      `json:"started_at,omitempty"`
}
