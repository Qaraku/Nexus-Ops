// Package config handles loading and validating the engine's runtime
// configuration from YAML files and environment variable overrides.
package config

import "time"

// Config is the top-level configuration structure for the Nexus-Ops engine.
type Config struct {
	Server       ServerConfig       `yaml:"server"`
	Orchestrator OrchestratorConfig `yaml:"orchestrator"`
	Memory       MemoryConfig       `yaml:"memory"`
	Tools        ToolsConfig        `yaml:"tools"`
}

// ServerConfig holds network-level settings for the transport layer.
type ServerConfig struct {
	GRPCPort   int    `yaml:"grpc_port"`
	WSPort     int    `yaml:"ws_port"`
	HealthPort int    `yaml:"health_port"`
	LogLevel   string `yaml:"log_level"`
}

// OrchestratorConfig controls the agent scheduler and workflow engine.
type OrchestratorConfig struct {
	MaxConcurrentAgents int           `yaml:"max_concurrent_agents"`
	WorkflowTimeout     time.Duration `yaml:"workflow_timeout"`
	SchedulerBufferSize int           `yaml:"scheduler_buffer_size"`
}

// MemoryConfig holds connection details for the vector database.
type MemoryConfig struct {
	Enabled        bool   `yaml:"enabled"`
	QdrantAddr     string `yaml:"qdrant_addr"`
	CollectionName string `yaml:"collection_name"`
	EmbeddingDim   int    `yaml:"embedding_dim"`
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
