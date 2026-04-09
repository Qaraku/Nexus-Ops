// Package types defines shared data structures used across multiple
// packages in the Nexus-Ops engine. These are the public contracts
// that cross package boundaries.
package types

import "time"

// WorkflowStatus represents the lifecycle state of a workflow execution.
type WorkflowStatus string

const (
	WorkflowPending   WorkflowStatus = "PENDING"
	WorkflowRunning   WorkflowStatus = "RUNNING"
	WorkflowCompleted WorkflowStatus = "COMPLETED"
	WorkflowFailed    WorkflowStatus = "FAILED"
	WorkflowCancelled WorkflowStatus = "CANCELLED"
)

// TaskStatus represents the lifecycle state of an individual task execution.
// It is intentionally coarse-grained and is mainly useful for UI/status views.
type TaskStatus string

const (
	TaskIdle     TaskStatus = "IDLE"
	TaskRunning  TaskStatus = "RUNNING"
	TaskFinished TaskStatus = "FINISHED"
	TaskErrored  TaskStatus = "ERRORED"
)

// ExecutionEvent represents a real-time progress signal emitted while a task
// is executing. It is streamed to WebSocket and gRPC clients.
type ExecutionEvent struct {
	TaskID    string    `json:"task_id"`
	Step      string    `json:"step"`                // e.g. "start" | "tool" | "finish" | "error"
	Content   string    `json:"content"`             // Human-readable event message
	ToolCall  string    `json:"tool_call,omitempty"` // Tool name invoked (if step == "act")
	Timestamp time.Time `json:"timestamp"`
}

// TaskResult holds the final output of a task execution.
type TaskResult struct {
	ExecutorID string        `json:"executor_id"`
	TaskID     string        `json:"task_id"`
	Success    bool          `json:"success"`
	Output     string        `json:"output"`
	Error      string        `json:"error,omitempty"`
	Duration   time.Duration `json:"duration"`
}
