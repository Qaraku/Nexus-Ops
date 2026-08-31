package executor

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os/exec"
	"path"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/nexus-ops/nexus-ops/internal/orchestrator"
	"github.com/nexus-ops/nexus-ops/pkg/types"
)

// DockerConfig defines the host-level policy used to launch disposable task
// containers. It deliberately has no privileged mode, Docker socket mount or
// arbitrary task-provided bind mounts.
type DockerConfig struct {
	Binary                 string
	DefaultImage           string
	Network                string
	MemoryLimit            string
	CPULimit               float64
	PidsLimit              int
	WorkspaceHostPath      string
	WorkspaceMountPath     string
	WorkspaceReadOnly      bool
	ReadOnlyRootFS         bool
	TmpfsSize              string
	MaxCapturedOutputBytes int
}

// DockerExecutor executes one task as a foreground, disposable Docker
// container. The Docker CLI is used instead of a daemon SDK to avoid adding a
// dependency and to keep Docker, Podman and future containerd adapters behind
// the same Executor interface.
//
// It is an execution boundary, not proof that an untrusted workload is safe:
// the daemon socket and any configured bind mount remain host privileges.
type DockerExecutor struct {
	id     string
	config DockerConfig
	logger *slog.Logger
}

// NewDocker creates a Docker-backed task executor.
func NewDocker(id string, config DockerConfig, logger *slog.Logger) *DockerExecutor {
	if logger == nil {
		logger = slog.Default()
	}
	return &DockerExecutor{id: id, config: config, logger: logger.With("executor", id, "backend", "docker")}
}

// Execute runs `docker run` and preserves the CmdExecutor contract: separate
// stdout/stderr events, process wait, structured failure kinds and bounded
// cleanup on context cancellation.
func (e *DockerExecutor) Execute(ctx context.Context, task orchestrator.TaskDef, execution orchestrator.ExecutionContext, events chan<- types.ExecutionEvent) types.TaskResult {
	started := time.Now()
	failBeforeStart := func(message string, kind types.TaskFailureKind) types.TaskResult {
		emitExecutionEvent(events, task.ID, execution.AttemptID, "error", message)
		return dockerFailure(e.id, started, task.ID, "", message, kind)
	}
	if err := ctx.Err(); err != nil {
		return failBeforeStart(err.Error(), failureKindForContext(err))
	}
	if strings.TrimSpace(task.Script) == "" {
		return failBeforeStart("executor: task.Script is required", types.TaskFailureStart)
	}
	args, containerName, err := e.runArgs(task, execution)
	if err != nil {
		return failBeforeStart(err.Error(), types.TaskFailureStart)
	}

	cmd := exec.Command(e.config.Binary, args...)
	cmd.Env = childProcessEnv(nil, task.ID, execution)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return failBeforeStart(fmt.Sprintf("docker stdout pipe: %v", err), types.TaskFailureStart)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return failBeforeStart(fmt.Sprintf("docker stderr pipe: %v", err), types.TaskFailureStart)
	}
	if err := cmd.Start(); err != nil {
		return failBeforeStart(fmt.Sprintf("docker start: %v", err), types.TaskFailureStart)
	}
	processStartedAt := time.Now().UTC()
	pgid := cmd.Process.Pid
	e.logger.Info("container started", "task", task.ID, "container", containerName, "image", task.Image)
	emitExecutionEvent(events, task.ID, execution.AttemptID, "start", "docker run "+containerName)

	var (
		mu              sync.Mutex
		outBuf          bytes.Buffer
		outputTruncated bool
		wg              sync.WaitGroup
	)
	wg.Add(2)
	readPipe := func(reader io.ReadCloser, stream types.ExecutionEventKind, capture bool) {
		defer wg.Done()
		defer reader.Close()
		scanner := bufio.NewScanner(reader)
		scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
		for scanner.Scan() {
			line := scanner.Text()
			emitExecutionEvent(events, task.ID, execution.AttemptID, stream, line)
			if capture {
				mu.Lock()
				if appendBoundedOutput(&outBuf, e.captureLimit(), line+"\n") {
					outputTruncated = true
				}
				mu.Unlock()
			}
		}
	}
	go readPipe(stdout, "stdout", true)
	go readPipe(stderr, "stderr", false)

	processDone := make(chan error, 1)
	go func() { processDone <- cmd.Wait() }()

	select {
	case <-ctx.Done():
		// docker run's client process is not a reliable ownership boundary for a
		// container. Kill and remove by the persisted-at-launch name first, then
		// reap the CLI process group.
		e.stopContainer(containerName)
		if err := syscall.Kill(-pgid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
			e.logger.Warn("kill docker client process group failed", "pgid", pgid, "error", err)
		}
		<-processDone
		wg.Wait()
		emitExecutionEvent(events, task.ID, execution.AttemptID, "error", "cancelled: "+ctx.Err().Error())
		result := dockerFailure(e.id, started, task.ID, capturedOutput(outBuf.String(), outputTruncated, e.captureLimit()), ctx.Err().Error(), failureKindForContext(ctx.Err()))
		result.ExitSignal = syscall.SIGKILL.String()
		return withStartedAt(result, processStartedAt)

	case waitErr := <-processDone:
		wg.Wait()
		if waitErr == nil {
			emitExecutionEvent(events, task.ID, execution.AttemptID, "finish", "exit 0")
			return withStartedAt(dockerResult(e.id, started, task.ID, true, capturedOutput(outBuf.String(), outputTruncated, e.captureLimit()), ""), processStartedAt)
		}

		emitExecutionEvent(events, task.ID, execution.AttemptID, "error", waitErr.Error())
		result := dockerFailure(e.id, started, task.ID, capturedOutput(outBuf.String(), outputTruncated, e.captureLimit()), waitErr.Error(), types.TaskFailureExecution)
		var exitErr *exec.ExitError
		if errors.As(waitErr, &exitErr) {
			if status, ok := exitErr.Sys().(syscall.WaitStatus); ok {
				if code := status.ExitStatus(); code >= 0 {
					result.ExitCode = &code
					// Docker reserves 125 for errors before it can execute the
					// requested container command (daemon/image/create failures).
					if code == 125 {
						result.FailureKind = types.TaskFailureStart
					} else {
						result.FailureKind = types.TaskFailureExitNonZero
					}
				}
				if signal := status.Signal(); signal > 0 {
					result.ExitSignal = signal.String()
				}
			}
		}
		return withStartedAt(result, processStartedAt)
	}
}

func (e *DockerExecutor) runArgs(task orchestrator.TaskDef, execution orchestrator.ExecutionContext) ([]string, string, error) {
	if strings.TrimSpace(e.config.Binary) == "" {
		return nil, "", errors.New("executor: Docker binary is required")
	}
	if strings.TrimSpace(e.config.Network) == "" {
		return nil, "", errors.New("executor: Docker network is required")
	}
	image := strings.TrimSpace(task.Image)
	if image == "" {
		image = strings.TrimSpace(e.config.DefaultImage)
	}
	if !ValidateDockerImage(image) {
		return nil, "", fmt.Errorf("executor: invalid Docker image %q", image)
	}
	if e.config.CPULimit < 0 || e.config.PidsLimit < 0 {
		return nil, "", errors.New("executor: Docker resource limits must not be negative")
	}
	if task.WorkingDir != "" && !path.IsAbs(task.WorkingDir) {
		return nil, "", errors.New("executor: Docker task working_dir must be absolute after resolution")
	}
	containerName := dockerContainerName(task.ID, execution)
	args := []string{
		"run", "--rm", "--init", "--name", containerName,
		"--network", e.config.Network,
		"--cap-drop", "ALL",
		"--security-opt", "no-new-privileges:true",
	}
	if e.config.MemoryLimit != "" {
		args = append(args, "--memory", e.config.MemoryLimit)
	}
	if e.config.CPULimit > 0 {
		args = append(args, "--cpus", strconv.FormatFloat(e.config.CPULimit, 'f', -1, 64))
	}
	if e.config.PidsLimit > 0 {
		args = append(args, "--pids-limit", strconv.Itoa(e.config.PidsLimit))
	}
	if e.config.ReadOnlyRootFS {
		args = append(args, "--read-only")
		tmpfsSize := e.config.TmpfsSize
		if tmpfsSize == "" {
			tmpfsSize = "64m"
		}
		args = append(args, "--tmpfs", "/tmp:rw,nosuid,nodev,size="+tmpfsSize)
	}
	if e.config.WorkspaceHostPath != "" {
		if !strings.HasPrefix(e.config.WorkspaceMountPath, "/") {
			return nil, "", errors.New("executor: Docker workspace mount path must be absolute")
		}
		mount := "type=bind,src=" + e.config.WorkspaceHostPath + ",dst=" + e.config.WorkspaceMountPath
		if e.config.WorkspaceReadOnly {
			mount += ",readonly"
		}
		args = append(args, "--mount", mount)
	}
	workingDir := task.WorkingDir
	if workingDir == "" && e.config.WorkspaceHostPath != "" {
		workingDir = e.config.WorkspaceMountPath
	}
	if workingDir != "" {
		args = append(args, "--workdir", workingDir)
	}
	for _, item := range taskExecutionEnv(task.Env, task.ID, execution) {
		args = append(args, "--env", item)
	}
	args = append(args, image, "bash", "-c", task.Script)
	return args, containerName, nil
}

func (e *DockerExecutor) stopContainer(containerName string) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	for _, args := range [][]string{{"kill", "--signal=KILL", containerName}, {"rm", "-f", containerName}} {
		if output, err := exec.CommandContext(ctx, e.config.Binary, args...).CombinedOutput(); err != nil && ctx.Err() == nil {
			e.logger.Debug("container cleanup command failed", "container", containerName, "args", args, "error", err, "output", strings.TrimSpace(string(output)))
		}
	}
}

func dockerContainerName(taskID string, execution orchestrator.ExecutionContext) string {
	identity := execution.AttemptID
	if identity == "" {
		identity = execution.WorkflowID + "-" + taskID + "-" + strconv.FormatInt(time.Now().UnixNano(), 10)
	}
	var builder strings.Builder
	builder.WriteString("nexusops-")
	for _, char := range strings.ToLower(identity) {
		if (char >= 'a' && char <= 'z') || (char >= '0' && char <= '9') || char == '_' || char == '.' || char == '-' {
			builder.WriteRune(char)
			continue
		}
		builder.WriteByte('-')
	}
	name := strings.Trim(builder.String(), "-.")
	if name == "nexusops" || name == "" {
		return "nexusops-task"
	}
	if len(name) > 120 {
		return name[:120]
	}
	return name
}

// ValidateDockerImage rejects empty, option-like and whitespace-containing
// image references before they are stored in an immutable workflow snapshot.
func ValidateDockerImage(image string) bool {
	if image == "" || strings.HasPrefix(image, "-") || len(image) > 255 {
		return false
	}
	return !strings.ContainsAny(image, " \t\r\n")
}

func (e *DockerExecutor) captureLimit() int {
	if e.config.MaxCapturedOutputBytes > 0 {
		return e.config.MaxCapturedOutputBytes
	}
	return DefaultMaxCapturedOutputBytes
}

func dockerResult(executorID string, started time.Time, taskID string, success bool, output, errMsg string) types.TaskResult {
	return types.TaskResult{ExecutorID: executorID, TaskID: taskID, Success: success, Output: output, Error: errMsg, Duration: time.Since(started)}
}

func dockerFailure(executorID string, started time.Time, taskID, output, errMsg string, kind types.TaskFailureKind) types.TaskResult {
	result := dockerResult(executorID, started, taskID, false, output, errMsg)
	result.FailureKind = kind
	return result
}

var _ Executor = (*DockerExecutor)(nil)
