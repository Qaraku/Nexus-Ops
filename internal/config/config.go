// Package config 负责加载与校验引擎运行时配置。
// 配置来源包括 YAML 文件以及环境变量覆盖。
package config

import "time"

// Config 是 Nexus-Ops 的顶层配置结构。
type Config struct {
	Server         ServerConfig         `yaml:"server"`
	Orchestrator   OrchestratorConfig   `yaml:"orchestrator"`
	Memory         MemoryConfig         `yaml:"memory"`
	Webhook        WebhookConfig        `yaml:"webhook"`
	Tools          ToolsConfig          `yaml:"tools"`
	RateLimit      RateLimitConfig      `yaml:"rate_limit"`
	CircuitBreaker CircuitBreakerConfig `yaml:"circuit_breaker"`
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
	MaxConcurrentTasks  int           `yaml:"max_concurrent_tasks"`
	WorkflowTimeout     time.Duration `yaml:"workflow_timeout"`
	TaskTimeout         time.Duration `yaml:"task_timeout"`
	SchedulerBufferSize int           `yaml:"scheduler_buffer_size"`
}

// MemoryConfig 表示向量记忆存储相关配置。
type MemoryConfig struct {
	Enabled        bool   `yaml:"enabled"`
	QdrantAddr     string `yaml:"qdrant_addr"`
	CollectionName string `yaml:"collection_name"`
	EmbeddingDim   int    `yaml:"embedding_dim"`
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

// ToolsConfig 聚合所有已注册工具的配置项。
type ToolsConfig struct {
	Shell   ShellToolConfig   `yaml:"shell"`
	Metrics MetricsToolConfig `yaml:"metrics"`
	Logs    LogsToolConfig    `yaml:"logs"`
}

// ShellToolConfig 定义受限 shell 执行器配置。
type ShellToolConfig struct {
	Enabled         bool          `yaml:"enabled"`
	AllowedCommands []string      `yaml:"allowed_commands"`
	Timeout         time.Duration `yaml:"timeout"`
}

// MetricsToolConfig 定义指标工具的 Prometheus 连接参数。
type MetricsToolConfig struct {
	PrometheusURL string        `yaml:"prometheus_url"`
	Timeout       time.Duration `yaml:"timeout"`
}

// LogsToolConfig 定义日志分析工具的访问边界。
type LogsToolConfig struct {
	BasePath string `yaml:"base_path"`
	MaxLines int    `yaml:"max_lines"`
}

// RateLimitConfig 控制全局令牌桶限流器，
// 用于保护 gRPC 与 HTTP 入口。
type RateLimitConfig struct {
	// Rate 表示每秒补充的 token 数量。
	Rate float64 `yaml:"rate"`
	// Burst 表示桶最多可容纳的 token 数量。
	Burst int `yaml:"burst"`
}

// CircuitBreakerConfig 控制工具执行熔断器参数。
type CircuitBreakerConfig struct {
	// MaxFailures 表示触发熔断的连续失败阈值。
	MaxFailures int `yaml:"max_failures"`
	// Timeout 表示熔断保持时长，超时后允许半开探测。
	Timeout time.Duration `yaml:"timeout"`
}
