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
	cfg    config.ExecutionConfig
	logger *slog.Logger
}

func newTaskExecution(logger *slog.Logger) taskExecution {
	if logger == nil {
		logger = slog.Default()
	}
	return taskExecution{logger: logger}
}

func (x *taskExecution) configure(cfg config.ExecutionConfig) {
	x.cfg = cfg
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
	if defaultExecutor != types.TaskExecutorLocal && defaultExecutor != types.TaskExecutorDocker {
		return fmt.Errorf("engine: unsupported default executor %q", defaultExecutor)
	}
	for _, node := range dag.Nodes {
		task := &node.Task
		if task.Executor == "" {
			task.Executor = defaultExecutor
		}
		switch task.Executor {
		case types.TaskExecutorLocal:
			if task.Image != "" {
				return fmt.Errorf("engine: task %q image requires Docker executor", task.ID)
			}
		case types.TaskExecutorDocker:
			if task.Image == "" {
				task.Image = x.cfg.Docker.DefaultImage
			}
			if !executor.ValidateDockerImage(task.Image) {
				return fmt.Errorf("engine: task %q requires a valid Docker image", task.ID)
			}
		default:
			return fmt.Errorf("engine: task %q has unsupported executor %q", task.ID, task.Executor)
		}
	}
	return nil
}

func (x *taskExecution) execute(ctx context.Context, task orchestrator.TaskDef, events chan<- types.ExecutionEvent) types.TaskResult {
	switch task.Executor {
	case types.TaskExecutorDocker:
		exec := executor.NewDocker(task.ID, executor.DockerConfig{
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
		return exec.Execute(ctx, task, events)
	case types.TaskExecutorLocal:
		fallthrough
	default:
		exec := executor.NewWithOptions(task.ID, x.logger, executor.Options{MaxCapturedOutputBytes: x.maxCapturedOutputBytes()})
		return exec.Execute(ctx, task, events)
	}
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
