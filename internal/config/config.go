// Package config handles loading and validating the engine's runtime
// configuration from YAML files and environment variable overrides.
package config

import "time"

// Config is the top-level configuration structure for the Nexus-Ops engine.
type Config struct {
	Server         ServerConfig         `yaml:"server"`
	Orchestrator   OrchestratorConfig   `yaml:"orchestrator"`
	Memory         MemoryConfig         `yaml:"memory"`
	Webhook        WebhookConfig        `yaml:"webhook"`
	Tools          ToolsConfig          `yaml:"tools"`
	RateLimit      RateLimitConfig      `yaml:"rate_limit"`
	CircuitBreaker CircuitBreakerConfig `yaml:"circuit_breaker"`
}

// ServerConfig holds network-level settings for the transport layer.
type ServerConfig struct {
	GRPCPort   int    `yaml:"grpc_port"`
	WSPort     int    `yaml:"ws_port"`
	HealthPort int    `yaml:"health_port"`
	LogLevel   string `yaml:"log_level"`
}

// OrchestratorConfig controls the task scheduler and workflow engine.
type OrchestratorConfig struct {
	MaxConcurrentTasks  int           `yaml:"max_concurrent_tasks"`
	WorkflowTimeout     time.Duration `yaml:"workflow_timeout"`
	TaskTimeout         time.Duration `yaml:"task_timeout"`
	SchedulerBufferSize int           `yaml:"scheduler_buffer_size"`
}

// MemoryConfig holds connection details for the vector database.
type MemoryConfig struct {
	Enabled        bool   `yaml:"enabled"`
	QdrantAddr     string `yaml:"qdrant_addr"`
	CollectionName string `yaml:"collection_name"`
	EmbeddingDim   int    `yaml:"embedding_dim"`
}

// WebhookConfig controls Git Webhook HTTP ingestion.
type WebhookConfig struct {
	Enabled       bool          `yaml:"enabled"`
	Port          int           `yaml:"port"`
	Path          string        `yaml:"path"`
	Secret        string        `yaml:"secret"`
	SubmitTimeout time.Duration `yaml:"submit_timeout"`
	MaxBodyBytes  int64         `yaml:"max_body_bytes"`
}

// ToolsConfig aggregates configuration for all registered DevOps tools.
type ToolsConfig struct {
	Shell   ShellToolConfig   `yaml:"shell"`
	Metrics MetricsToolConfig `yaml:"metrics"`
	Logs    LogsToolConfig    `yaml:"logs"`
}

// ShellToolConfig governs the sandboxed shell executor.
type ShellToolConfig struct {
	Enabled         bool          `yaml:"enabled"`
	AllowedCommands []string      `yaml:"allowed_commands"`
	Timeout         time.Duration `yaml:"timeout"`
}

// MetricsToolConfig holds Prometheus connection settings.
type MetricsToolConfig struct {
	PrometheusURL string        `yaml:"prometheus_url"`
	Timeout       time.Duration `yaml:"timeout"`
}

// LogsToolConfig defines boundaries for the log analyzer tool.
type LogsToolConfig struct {
	BasePath string `yaml:"base_path"`
	MaxLines int    `yaml:"max_lines"`
}

// RateLimitConfig controls the global token-bucket rate limiter
// protecting gRPC and HTTP ingress endpoints.
type RateLimitConfig struct {
	// Rate is the number of tokens replenished per second.
	Rate float64 `yaml:"rate"`
	// Burst is the maximum number of tokens the bucket can hold.
	Burst int `yaml:"burst"`
}

// CircuitBreakerConfig controls the tool-execution circuit breaker.
type CircuitBreakerConfig struct {
	// MaxFailures is the consecutive failure count that trips the breaker.
	MaxFailures int `yaml:"max_failures"`
	// Timeout is how long the breaker stays open before allowing a probe.
	Timeout time.Duration `yaml:"timeout"`
}
