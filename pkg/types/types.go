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

// AgentStatus represents the lifecycle state of an individual agent.
type AgentStatus string

const (
	AgentIdle     AgentStatus = "IDLE"
	AgentRunning  AgentStatus = "RUNNING"
	AgentFinished AgentStatus = "FINISHED"
	AgentErrored  AgentStatus = "ERRORED"
)

// ReasoningEvent is emitted by an agent at each sub-step of its
// reasoning loop and streamed to WebSocket clients in real-time.
type ReasoningEvent struct {
	AgentID   string    `json:"agent_id"`
	Step      string    `json:"step"`                // "observe" | "think" | "act" | "reflect"
	Content   string    `json:"content"`             // Human-readable reasoning text
	ToolCall  string    `json:"tool_call,omitempty"` // Tool name invoked (if step == "act")
	Timestamp time.Time `json:"timestamp"`
}

// TaskResult holds the final output of an agent's task execution.
type TaskResult struct {
	AgentID  string        `json:"agent_id"`
	TaskID   string        `json:"task_id"`
	Success  bool          `json:"success"`
	Output   string        `json:"output"`
	Error    string        `json:"error,omitempty"`
	Duration time.Duration `json:"duration"`
}
