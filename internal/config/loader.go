package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/nexus-ops/nexus-ops/pkg/types"

	"gopkg.in/yaml.v3"
)

// defaults 定义配置默认值。
// 当 YAML 未显式配置某字段时，将使用这里的默认设置。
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
	Execution: ExecutionConfig{
		DefaultExecutor:        types.TaskExecutorLocal,
		MaxCapturedOutputBytes: 1 << 20,
		MaxLogBytesPerAttempt:  4 << 20,
		Docker: DockerExecutorConfig{
			Binary:             "docker",
			Network:            "none",
			WorkspaceMountPath: "/workspace",
			WorkspaceReadOnly:  true,
			ReadOnlyRootFS:     true,
			TmpfsSize:          "64m",
		},
	},
	Webhook: WebhookConfig{
		Enabled:       false,
		Port:          8091,
		Path:          "/webhooks/git/push",
		SubmitTimeout: 10 * time.Second,
		MaxBodyBytes:  1 << 20,
	},
}

// Load 从指定路径读取 YAML 配置，
// 并与默认值合并后返回最终 Config。
func Load(path string) (*Config, error) {
	cfg := defaults // 浅拷贝默认值，未覆盖字段沿用 defaults。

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

// validate 对加载后的配置做基础合法性校验。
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
	if c.Orchestrator.MaxConcurrentTasksPerWorkflow < 0 {
		return fmt.Errorf("max_concurrent_tasks_per_workflow must be >= 0")
	}
	if c.Orchestrator.WorkflowTimeout <= 0 {
		return fmt.Errorf("workflow_timeout must be > 0")
	}
	if c.Orchestrator.TaskTimeout <= 0 {
		return fmt.Errorf("task_timeout must be > 0")
	}
	if c.Execution.DefaultExecutor != types.TaskExecutorLocal && c.Execution.DefaultExecutor != types.TaskExecutorDocker {
		return fmt.Errorf("invalid execution.default_executor: %q", c.Execution.DefaultExecutor)
	}
	if c.Execution.MaxCapturedOutputBytes <= 0 || c.Execution.MaxCapturedOutputBytes > 32<<20 {
		return fmt.Errorf("execution.max_captured_output_bytes must be between 1 and %d", 32<<20)
	}
	if c.Execution.MaxLogBytesPerAttempt <= 0 || c.Execution.MaxLogBytesPerAttempt > 64<<20 {
		return fmt.Errorf("execution.max_log_bytes_per_attempt must be between 1 and %d", 64<<20)
	}
	docker := c.Execution.Docker
	if strings.TrimSpace(docker.Binary) == "" {
		return fmt.Errorf("execution.docker.binary is required")
	}
	if strings.TrimSpace(docker.Network) == "" {
		return fmt.Errorf("execution.docker.network is required")
	}
	if docker.CPULimit < 0 {
		return fmt.Errorf("execution.docker.cpu_limit must be >= 0")
	}
	if docker.PidsLimit < 0 {
		return fmt.Errorf("execution.docker.pids_limit must be >= 0")
	}
	if docker.WorkspaceHostPath != "" {
		if !filepath.IsAbs(docker.WorkspaceHostPath) {
			return fmt.Errorf("execution.docker.workspace_host_path must be absolute")
		}
		if !filepath.IsAbs(docker.WorkspaceMountPath) {
			return fmt.Errorf("execution.docker.workspace_mount_path must be absolute")
		}
	}
	if c.Execution.DefaultExecutor == types.TaskExecutorDocker && strings.TrimSpace(docker.DefaultImage) == "" {
		return fmt.Errorf("execution.docker.default_image is required when Docker is the default executor")
	}
	// 仅在开启 Webhook 时校验其子配置。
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
