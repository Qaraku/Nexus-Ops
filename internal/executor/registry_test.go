package executor

import (
	"context"
	"testing"

	"github.com/nexus-ops/nexus-ops/internal/orchestrator"
	"github.com/nexus-ops/nexus-ops/pkg/types"
)

type registryStubExecutor struct {
	id string
}

func (e *registryStubExecutor) Execute(context.Context, orchestrator.TaskDef, orchestrator.ExecutionContext, chan<- types.ExecutionEvent) types.TaskResult {
	return types.TaskResult{ExecutorID: e.id, Success: true}
}

func TestRegistryRegisterResolveAndCreate(t *testing.T) {
	registry := NewRegistry()
	kind := types.TaskExecutor("stub")
	if err := registry.Register(kind, func(task *orchestrator.TaskDef) error {
		task.Image = "resolved"
		return nil
	}, func(taskID string) Executor {
		return &registryStubExecutor{id: taskID}
	}); err != nil {
		t.Fatalf("Register() error: %v", err)
	}

	task := orchestrator.TaskDef{ID: "task-1"}
	if err := registry.Resolve(kind, &task); err != nil {
		t.Fatalf("Resolve() error: %v", err)
	}
	if task.Image != "resolved" {
		t.Fatalf("resolved Image = %q, want resolved", task.Image)
	}

	exec, err := registry.Create(kind, "task-1")
	if err != nil {
		t.Fatalf("Create() error: %v", err)
	}
	result := exec.Execute(context.Background(), task, orchestrator.ExecutionContext{}, nil)
	if result.ExecutorID != "task-1" {
		t.Fatalf("ExecutorID = %q, want task-1", result.ExecutorID)
	}
}

func TestRegistryRejectsDuplicateAndUnknownBackend(t *testing.T) {
	registry := NewRegistry()
	kind := types.TaskExecutor("stub")
	factory := func(taskID string) Executor { return &registryStubExecutor{id: taskID} }
	if err := registry.Register(kind, nil, factory); err != nil {
		t.Fatalf("Register() error: %v", err)
	}
	if err := registry.Register(kind, nil, factory); err == nil {
		t.Fatal("duplicate Register() succeeded")
	}
	if err := registry.Resolve(types.TaskExecutor("missing"), &orchestrator.TaskDef{}); err == nil {
		t.Fatal("Resolve() with unknown backend succeeded")
	}
	if _, err := registry.Create(types.TaskExecutor("missing"), "task-1"); err == nil {
		t.Fatal("Create() with unknown backend succeeded")
	}
}
