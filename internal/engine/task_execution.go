package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/nexus-ops/nexus-ops/internal/config"
	"github.com/nexus-ops/nexus-ops/internal/executor"
	"github.com/nexus-ops/nexus-ops/internal/orchestrator"
	"github.com/nexus-ops/nexus-ops/pkg/types"
)

const defaultMaxLogBytesPerAttempt = 4 << 20

// taskExecution owns the host-side policy for resolving a Task's execution
// backend and constructing the concrete Executor used for one attempt.
// Submitted definitions are resolved before persistence, so later config
// changes cannot silently alter unfinished workflows during recovery.
type taskExecution struct {
	cfg      config.ExecutionConfig
	logger   *slog.Logger
	registry *executor.Registry
}

func newTaskExecution(logger *slog.Logger) taskExecution {
	if logger == nil {
		logger = slog.Default()
	}
	return taskExecution{logger: logger, registry: executor.NewRegistry()}
}

func (x *taskExecution) configure(cfg config.ExecutionConfig) {
	x.cfg = cfg
}

// registerBuiltinExecutors is the composition point for the execution backends
// shipped with Nexus-Ops. Runtime dispatch later depends only on Registry.
func (x *taskExecution) registerBuiltinExecutors() error {
	if x.registry == nil {
		x.registry = executor.NewRegistry()
	}
	if err := x.registry.Register(types.TaskExecutorLocal, func(task *orchestrator.TaskDef) error {
		if task.Image != "" {
			return fmt.Errorf("image is not supported by local executor")
		}
		return nil
	}, func(taskID string) executor.Executor {
		return executor.NewWithOptions(taskID, x.logger, executor.Options{MaxCapturedOutputBytes: x.maxCapturedOutputBytes()})
	}); err != nil {
		return err
	}
	if err := x.registry.Register(types.TaskExecutorDocker, func(task *orchestrator.TaskDef) error {
		if task.Image == "" {
			task.Image = x.cfg.Docker.DefaultImage
		}
		if !executor.ValidateDockerImage(task.Image) {
			return fmt.Errorf("valid Docker image is required")
		}
		return nil
	}, func(taskID string) executor.Executor {
		return executor.NewDocker(taskID, executor.DockerConfig{
			Binary:                 dockerBinary(x.cfg.Docker.Binary),
			DefaultImage:           x.cfg.Docker.DefaultImage,
			Network:                dockerNetwork(x.cfg.Docker.Network),
			MemoryLimit:            x.cfg.Docker.MemoryLimit,
			CPULimit:               x.cfg.Docker.CPULimit,
			PidsLimit:              x.cfg.Docker.PidsLimit,
			WorkspaceHostPath:      x.cfg.Docker.WorkspaceHostPath,
			WorkspaceMountPath:     dockerWorkspaceMountPath(x.cfg.Docker.WorkspaceMountPath),
			WorkspaceReadOnly:      x.cfg.Docker.WorkspaceReadOnly,
			ReadOnlyRootFS:         x.cfg.Docker.ReadOnlyRootFS,
			TmpfsSize:              x.cfg.Docker.TmpfsSize,
			MaxCapturedOutputBytes: x.maxCapturedOutputBytes(),
		}, x.logger)
	}); err != nil {
		return err
	}
	return nil
}

// resolve freezes the effective executor/image into the parsed DAG before the
// workflow definition is persisted.
func (x *taskExecution) resolve(dag *orchestrator.DAG) error {
	if dag == nil {
		return errors.New("engine: workflow DAG is required")
	}
	defaultExecutor := x.cfg.DefaultExecutor
	if defaultExecutor == "" {
		defaultExecutor = types.TaskExecutorLocal
	}
	for _, node := range dag.Nodes {
		task := &node.Task
		if task.Executor == "" {
			task.Executor = defaultExecutor
		}
		if err := x.registry.Resolve(task.Executor, task); err != nil {
			return fmt.Errorf("engine: task %q executor %q: %w", task.ID, task.Executor, err)
		}
	}
	return nil
}

func (x *taskExecution) execute(ctx context.Context, task orchestrator.TaskDef, execution orchestrator.ExecutionContext, events chan<- types.ExecutionEvent) types.TaskResult {
	exec, err := x.registry.Create(task.Executor, task.ID)
	if err != nil {
		return types.TaskResult{
			ExecutorID:  task.ID,
			TaskID:      task.ID,
			Error:       err.Error(),
			FailureKind: types.TaskFailureStart,
		}
	}
	return exec.Execute(ctx, task, execution, events)
}

func (x *taskExecution) maxCapturedOutputBytes() int {
	if x.cfg.MaxCapturedOutputBytes > 0 {
		return x.cfg.MaxCapturedOutputBytes
	}
	return executor.DefaultMaxCapturedOutputBytes
}

func (x *taskExecution) maxLogBytesPerAttempt() int {
	if x.cfg.MaxLogBytesPerAttempt > 0 {
		return x.cfg.MaxLogBytesPerAttempt
	}
	return defaultMaxLogBytesPerAttempt
}

func dockerBinary(value string) string {
	if value == "" {
		return "docker"
	}
	return value
}

func dockerNetwork(value string) string {
	if value == "" {
		return "none"
	}
	return value
}

func dockerWorkspaceMountPath(value string) string {
	if value == "" {
		return "/workspace"
	}
	return value
}
