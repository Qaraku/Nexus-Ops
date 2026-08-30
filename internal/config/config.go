// Package config 负责加载与校验引擎运行时配置。
// 配置来源包括 YAML 文件以及环境变量覆盖。
package config

import (
	"time"

	"github.com/nexus-ops/nexus-ops/pkg/types"
)

// Config 是 Nexus-Ops 的顶层配置结构。
type Config struct {
	Server       ServerConfig       `yaml:"server"`
	Orchestrator OrchestratorConfig `yaml:"orchestrator"`
	Execution    ExecutionConfig    `yaml:"execution"`
	Webhook      WebhookConfig      `yaml:"webhook"`
	RateLimit    RateLimitConfig    `yaml:"rate_limit"`
}

// ExecutionConfig selects the default backend for submitted tasks. Individual
// task definitions may explicitly select a supported backend and image.
type ExecutionConfig struct {
	DefaultExecutor types.TaskExecutor `yaml:"default_executor"`
	// MaxCapturedOutputBytes bounds the stdout returned in a TaskResult. It
	// does not change streaming events; those have a separate durable log cap.
	MaxCapturedOutputBytes int `yaml:"max_captured_output_bytes"`
	// MaxLogBytesPerAttempt bounds persisted stdout/stderr for one attempt.
	// The Engine retains both the head and tail; structured lifecycle events
	// are persisted outside this byte budget.
	MaxLogBytesPerAttempt int                  `yaml:"max_log_bytes_per_attempt"`
	Docker                DockerExecutorConfig `yaml:"docker"`
}

// DockerExecutorConfig contains host-level container execution policy. It is
// intentionally narrow: arbitrary mounts, privileged mode and Docker socket
// forwarding are not task-level features.
type DockerExecutorConfig struct {
	Binary             string  `yaml:"binary"`
	DefaultImage       string  `yaml:"default_image"`
	Network            string  `yaml:"network"`
	MemoryLimit        string  `yaml:"memory_limit"`
	CPULimit           float64 `yaml:"cpu_limit"`
	PidsLimit          int     `yaml:"pids_limit"`
	WorkspaceHostPath  string  `yaml:"workspace_host_path"`
	WorkspaceMountPath string  `yaml:"workspace_mount_path"`
	WorkspaceReadOnly  bool    `yaml:"workspace_read_only"`
	ReadOnlyRootFS     bool    `yaml:"read_only_rootfs"`
	TmpfsSize          string  `yaml:"tmpfs_size"`
}

// ServerConfig 表示传输层网络配置。
type ServerConfig struct {
	GRPCPort   int    `yaml:"grpc_port"`
	WSPort     int    `yaml:"ws_port"`
	HealthPort int    `yaml:"health_port"`
	LogLevel   string `yaml:"log_level"`
}

// OrchestratorConfig 控制任务调度与工作流执行参数。
type OrchestratorConfig struct {
	// MaxConcurrentTasks is the Engine-wide process-slot limit shared by all
	// workflows in this single instance.
	MaxConcurrentTasks int `yaml:"max_concurrent_tasks"`
	// MaxConcurrentTasksPerWorkflow bounds one workflow's share. Zero inherits
	// MaxConcurrentTasks, preserving full throughput when it is the only run.
	MaxConcurrentTasksPerWorkflow int           `yaml:"max_concurrent_tasks_per_workflow"`
	WorkflowTimeout               time.Duration `yaml:"workflow_timeout"`
	TaskTimeout                   time.Duration `yaml:"task_timeout"`
	SchedulerBufferSize           int           `yaml:"scheduler_buffer_size"`
}

// WebhookConfig 控制 Git Webhook 的 HTTP 接入参数。
type WebhookConfig struct {
	Enabled       bool          `yaml:"enabled"`
	Port          int           `yaml:"port"`
	Path          string        `yaml:"path"`
	Secret        string        `yaml:"secret"`
	SubmitTimeout time.Duration `yaml:"submit_timeout"`
	MaxBodyBytes  int64         `yaml:"max_body_bytes"`
}

// RateLimitConfig 控制全局令牌桶限流器，
// 用于保护 gRPC 与 HTTP 入口。
type RateLimitConfig struct {
	// Rate 表示每秒补充的 token 数量。
	Rate float64 `yaml:"rate"`
	// Burst 表示桶最多可容纳的 token 数量。
	Burst int `yaml:"burst"`
}
