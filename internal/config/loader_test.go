package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoad_ValidConfig(t *testing.T) {
	// 创建带覆盖项的临时 YAML 配置文件。
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")

	yaml := `
server:
  grpc_port: 9999
  ws_port: 8888
  log_level: "debug"
orchestrator:
  max_concurrent_tasks: 5
`
	if err := os.WriteFile(path, []byte(yaml), 0644); err != nil {
		t.Fatalf("write temp config: %v", err)
	}

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}

	// 覆盖项断言。
	if cfg.Server.GRPCPort != 9999 {
		t.Errorf("GRPCPort = %d, want 9999", cfg.Server.GRPCPort)
	}
	if cfg.Server.WSPort != 8888 {
		t.Errorf("WSPort = %d, want 8888", cfg.Server.WSPort)
	}
	if cfg.Server.LogLevel != "debug" {
		t.Errorf("LogLevel = %q, want %q", cfg.Server.LogLevel, "debug")
	}
	if cfg.Orchestrator.MaxConcurrentTasks != 5 {
		t.Errorf("MaxConcurrentTasks = %d, want 5", cfg.Orchestrator.MaxConcurrentTasks)
	}

	// 未覆盖字段应保持默认值。
	if cfg.Server.HealthPort != 8086 {
		t.Errorf("HealthPort = %d, want 8086", cfg.Server.HealthPort)
	}
}

func TestLoad_MissingFile(t *testing.T) {
	_, err := Load("/nonexistent/path/config.yaml")
	if err == nil {
		t.Fatal("expected error for missing file, got nil")
	}
}

func TestLoad_InvalidYAML(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "bad.yaml")
	// 构造 yaml.v3 会拒绝的缩进错误。
	if err := os.WriteFile(path, []byte("server:\n\t grpc_port:\n  - broken\n  key: [unterminated"), 0644); err != nil {
		t.Fatalf("write temp config: %v", err)
	}

	_, err := Load(path)
	if err == nil {
		t.Fatal("expected error for invalid YAML, got nil")
	}
}

func TestLoad_InvalidPort(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")

	yaml := `
server:
  grpc_port: -1
`
	if err := os.WriteFile(path, []byte(yaml), 0644); err != nil {
		t.Fatalf("write temp config: %v", err)
	}

	_, err := Load(path)
	if err == nil {
		t.Fatal("expected validation error for invalid port, got nil")
	}
}

func TestLoad_DockerDefaultRequiresImage(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("execution:\n  default_executor: docker\n"), 0644); err != nil {
		t.Fatalf("write temp config: %v", err)
	}
	_, err := Load(path)
	if err == nil {
		t.Fatal("Load() error = nil, want Docker default image validation failure")
	}
}

func TestLoad_DockerExecutorConfig(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	yaml := `
execution:
  default_executor: docker
  docker:
    default_image: bash:5.2
    memory_limit: 256m
    cpu_limit: 0.5
    pids_limit: 64
`
	if err := os.WriteFile(path, []byte(yaml), 0644); err != nil {
		t.Fatalf("write temp config: %v", err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	if cfg.Execution.DefaultExecutor != "docker" || cfg.Execution.Docker.DefaultImage != "bash:5.2" || cfg.Execution.Docker.PidsLimit != 64 {
		t.Fatalf("Docker config = %+v, want parsed values", cfg.Execution)
	}
}

func TestLoad_InvalidPerWorkflowTaskLimit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("orchestrator:\n  max_concurrent_tasks_per_workflow: -1\n"), 0644); err != nil {
		t.Fatalf("write temp config: %v", err)
	}
	if _, err := Load(path); err == nil {
		t.Fatal("Load() error = nil, want invalid per-workflow task limit")
	}
}

func TestLoad_ExecutionOutputLimits(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("execution:\n  max_captured_output_bytes: 12\n  max_log_bytes_per_attempt: 34\n"), 0644); err != nil {
		t.Fatalf("write temp config: %v", err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	if cfg.Execution.MaxCapturedOutputBytes != 12 || cfg.Execution.MaxLogBytesPerAttempt != 34 {
		t.Fatalf("execution output limits = %+v", cfg.Execution)
	}
}

func TestLoad_RejectsInvalidExecutionOutputLimits(t *testing.T) {
	for _, yaml := range []string{
		"execution:\n  max_captured_output_bytes: 0\n",
		"execution:\n  max_log_bytes_per_attempt: 0\n",
	} {
		path := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(path, []byte(yaml), 0644); err != nil {
			t.Fatalf("write temp config: %v", err)
		}
		if _, err := Load(path); err == nil {
			t.Fatalf("Load(%q) error = nil, want validation failure", yaml)
		}
	}
}
