package config

import (
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

// Default values applied when the YAML file omits a field.
var defaults = Config{
	Server: ServerConfig{
		GRPCPort:   50051,
		WSPort:     8080,
		HealthPort: 8086,
		LogLevel:   "info",
	},
	Orchestrator: OrchestratorConfig{
		MaxConcurrentTasks:  10,
		WorkflowTimeout:     5 * time.Minute,
		TaskTimeout:         5 * time.Minute,
		SchedulerBufferSize: 100,
	},
	Memory: MemoryConfig{
		Enabled:        false,
		QdrantAddr:     "localhost:6333",
		CollectionName: "nexus_memory",
		EmbeddingDim:   384,
	},
	Webhook: WebhookConfig{
		Enabled:       false,
		Port:          8091,
		Path:          "/webhooks/git/push",
		SubmitTimeout: 10 * time.Second,
		MaxBodyBytes:  1 << 20,
	},
	Tools: ToolsConfig{
		Shell: ShellToolConfig{
			Enabled: true,
			AllowedCommands: []string{
				"cat", "grep", "tail", "head",
				"df", "uptime", "ps", "free",
			},
			Timeout: 30 * time.Second,
		},
		Metrics: MetricsToolConfig{
			PrometheusURL: "http://localhost:9090",
			Timeout:       10 * time.Second,
		},
		Logs: LogsToolConfig{
			BasePath: "/var/log",
			MaxLines: 1000,
		},
	},
}

// Load reads a YAML configuration file from the given path, merges it
// with sensible defaults, and returns the resulting Config. If the file
// cannot be read or parsed, an error is returned.
func Load(path string) (*Config, error) {
	cfg := defaults // shallow copy of defaults

	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("config: read %s: %w", path, err)
	}

	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("config: parse %s: %w", path, err)
	}

	if err := cfg.validate(); err != nil {
		return nil, fmt.Errorf("config: validate: %w", err)
	}

	return &cfg, nil
}

// validate performs basic sanity checks on the loaded configuration.
func (c *Config) validate() error {
	if c.Server.GRPCPort <= 0 || c.Server.GRPCPort > 65535 {
		return fmt.Errorf("invalid grpc_port: %d", c.Server.GRPCPort)
	}
	if c.Server.WSPort <= 0 || c.Server.WSPort > 65535 {
		return fmt.Errorf("invalid ws_port: %d", c.Server.WSPort)
	}
	if c.Server.HealthPort <= 0 || c.Server.HealthPort > 65535 {
		return fmt.Errorf("invalid health_port: %d", c.Server.HealthPort)
	}
	if c.Orchestrator.MaxConcurrentTasks <= 0 {
		return fmt.Errorf("max_concurrent_tasks must be > 0")
	}
	if c.Orchestrator.WorkflowTimeout <= 0 {
		return fmt.Errorf("workflow_timeout must be > 0")
	}
	if c.Orchestrator.TaskTimeout <= 0 {
		return fmt.Errorf("task_timeout must be > 0")
	}
	if c.Webhook.Enabled {
		if c.Webhook.Port <= 0 || c.Webhook.Port > 65535 {
			return fmt.Errorf("invalid webhook.port: %d", c.Webhook.Port)
		}
		if c.Webhook.Path == "" || c.Webhook.Path[0] != '/' {
			return fmt.Errorf("invalid webhook.path: %q", c.Webhook.Path)
		}
		if c.Webhook.SubmitTimeout <= 0 {
			return fmt.Errorf("webhook.submit_timeout must be > 0")
		}
		if c.Webhook.MaxBodyBytes <= 0 {
			return fmt.Errorf("webhook.max_body_bytes must be > 0")
		}
	}
	return nil
}
