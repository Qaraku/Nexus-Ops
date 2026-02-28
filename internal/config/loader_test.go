package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoad_ValidConfig(t *testing.T) {
	// Create a temporary YAML file with overrides.
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")

	yaml := `
server:
  grpc_port: 9999
  ws_port: 8888
  log_level: "debug"
orchestrator:
  max_concurrent_agents: 5
`
	if err := os.WriteFile(path, []byte(yaml), 0644); err != nil {
		t.Fatalf("write temp config: %v", err)
	}

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}

	// Overridden values.
	if cfg.Server.GRPCPort != 9999 {
		t.Errorf("GRPCPort = %d, want 9999", cfg.Server.GRPCPort)
	}
	if cfg.Server.WSPort != 8888 {
		t.Errorf("WSPort = %d, want 8888", cfg.Server.WSPort)
	}
	if cfg.Server.LogLevel != "debug" {
		t.Errorf("LogLevel = %q, want %q", cfg.Server.LogLevel, "debug")
	}
	if cfg.Orchestrator.MaxConcurrentAgents != 5 {
		t.Errorf("MaxConcurrentAgents = %d, want 5", cfg.Orchestrator.MaxConcurrentAgents)
	}

	// Defaults should be preserved for fields not overridden.
	if cfg.Memory.QdrantAddr != "localhost:6334" {
		t.Errorf("QdrantAddr = %q, want default", cfg.Memory.QdrantAddr)
	}
	if cfg.Tools.Shell.Enabled != true {
		t.Error("Shell.Enabled should default to true")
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
	// Indentation error that yaml.v3 rejects: mapping value in wrong context.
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
