package executor

import (
	"fmt"

	"github.com/nexus-ops/nexus-ops/internal/orchestrator"
	"github.com/nexus-ops/nexus-ops/pkg/types"
)

// Factory creates one Executor instance for a task attempt.
// Factories are registered once during Engine composition; dispatch only needs
// the persisted backend kind and no longer knows concrete executor types.
type Factory func(taskID string) Executor

// TaskResolver resolves backend-specific defaults and validates the task fields
// owned by that backend before the workflow definition is persisted.
type TaskResolver func(task *orchestrator.TaskDef) error

type backendRegistration struct {
	resolve TaskResolver
	factory Factory
}

// Registry maps a persisted executor kind to the backend-specific behavior
// needed both at definition-freeze time and at attempt execution time.
// Registration is expected during startup before workflows begin executing.
type Registry struct {
	backends map[types.TaskExecutor]backendRegistration
}

func NewRegistry() *Registry {
	return &Registry{backends: make(map[types.TaskExecutor]backendRegistration)}
}

func (r *Registry) Register(kind types.TaskExecutor, resolve TaskResolver, factory Factory) error {
	if kind == "" {
		return fmt.Errorf("executor: registry kind is required")
	}
	if factory == nil {
		return fmt.Errorf("executor: factory for %q is nil", kind)
	}
	if r.backends == nil {
		r.backends = make(map[types.TaskExecutor]backendRegistration)
	}
	if _, exists := r.backends[kind]; exists {
		return fmt.Errorf("executor: backend %q is already registered", kind)
	}
	r.backends[kind] = backendRegistration{resolve: resolve, factory: factory}
	return nil
}

func (r *Registry) Resolve(kind types.TaskExecutor, task *orchestrator.TaskDef) error {
	if r == nil {
		return fmt.Errorf("executor: registry is not configured")
	}
	backend, ok := r.backends[kind]
	if !ok {
		return fmt.Errorf("executor: backend %q is not registered", kind)
	}
	if task == nil {
		return fmt.Errorf("executor: task is required")
	}
	if backend.resolve == nil {
		return nil
	}
	return backend.resolve(task)
}

func (r *Registry) Create(kind types.TaskExecutor, taskID string) (Executor, error) {
	if r == nil {
		return nil, fmt.Errorf("executor: registry is not configured")
	}
	backend, ok := r.backends[kind]
	if !ok {
		return nil, fmt.Errorf("executor: backend %q is not registered", kind)
	}
	exec := backend.factory(taskID)
	if exec == nil {
		return nil, fmt.Errorf("executor: factory for %q returned nil", kind)
	}
	return exec, nil
}
