package executor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/nexus-ops/nexus-ops/internal/orchestrator"
	"github.com/nexus-ops/nexus-ops/pkg/types"
)

func TestExecutionEventDeliveryPolicy(t *testing.T) {
	events := make(chan types.ExecutionEvent, 1)
	events <- types.ExecutionEvent{Kind: "occupied"}

	// stdout/stderr are best-effort: a full queue drops them immediately.
	emitExecutionEvent(events, "task", "att", "stdout", "noisy output")
	if len(events) != 1 {
		t.Fatalf("full queue length = %d, want 1 after dropped stdout", len(events))
	}

	// Lifecycle events are reliable: they wait for queue capacity instead of
	// silently disappearing behind noisy output.
	done := make(chan struct{})
	go func() {
		emitExecutionEvent(events, "task", "att", "finish", "exit 0")
		close(done)
	}()

	select {
	case <-done:
		t.Fatal("finish event returned while queue was still full")
	case <-time.After(10 * time.Millisecond):
	}

	<-events // release the occupied slot
	select {
	case ev := <-events:
		if ev.Kind != "finish" || ev.AttemptID != "att" {
			t.Fatalf("reliable lifecycle event = %+v", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("finish event was not delivered after queue capacity became available")
	}
	<-done
}

func TestExecutorsEmitPreLaunchFailureEvents(t *testing.T) {
	t.Run("cmd", func(t *testing.T) {
		events := make(chan types.ExecutionEvent, 1)
		result := New("task", slog.New(slog.NewTextHandler(io.Discard, nil))).Execute(
			context.Background(),
			orchestrator.TaskDef{ID: "task"},
			orchestrator.ExecutionContext{AttemptID: "att-cmd-start"},
			events,
		)
		if result.Success || result.FailureKind != types.TaskFailureStart {
			t.Fatalf("cmd pre-launch result = %+v", result)
		}
		assertErrorEvent(t, events, "att-cmd-start")
	})

	t.Run("docker", func(t *testing.T) {
		events := make(chan types.ExecutionEvent, 1)
		result := NewDocker("task", DockerConfig{Binary: "docker"}, slog.New(slog.NewTextHandler(io.Discard, nil))).Execute(
			context.Background(),
			orchestrator.TaskDef{ID: "task", Script: "true", Image: "bash:5.2"},
			orchestrator.ExecutionContext{AttemptID: "att-docker-start"},
			events,
		)
		if result.Success || result.FailureKind != types.TaskFailureStart {
			t.Fatalf("docker pre-launch result = %+v", result)
		}
		assertErrorEvent(t, events, "att-docker-start")
	})
}

func assertErrorEvent(t *testing.T, events <-chan types.ExecutionEvent, attemptID string) {
	t.Helper()
	select {
	case ev := <-events:
		if ev.Kind != "error" || ev.AttemptID != attemptID || ev.Content == "" {
			t.Fatalf("pre-launch error event = %+v", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("missing pre-launch error event")
	}
}

func TestCmdExecutor_CancelKillsProcessGroup(t *testing.T) {
	testCmdExecutorStopsChild(t, func() (context.Context, context.CancelFunc) {
		return context.WithCancel(context.Background())
	}, true)
}

func TestCmdExecutor_TimeoutKillsProcessGroup(t *testing.T) {
	testCmdExecutorStopsChild(t, func() (context.Context, context.CancelFunc) {
		return context.WithTimeout(context.Background(), 100*time.Millisecond)
	}, false)
}

func TestCmdExecutor_ExposesExecutionIdentityEnvironment(t *testing.T) {
	exec := New("task", slog.New(slog.NewTextHandler(io.Discard, nil)))
	result := exec.Execute(context.Background(), orchestrator.TaskDef{
		ID:     "task",
		Script: "printf '%s/%s/%s' \"$NEXUSOPS_WORKFLOW_ID\" \"$NEXUSOPS_TASK_ID\" \"$NEXUSOPS_ATTEMPT_ID\"",
	}, orchestrator.ExecutionContext{WorkflowID: "wf-1", AttemptID: "att-2"}, make(chan types.ExecutionEvent, 8))
	if !result.Success || strings.TrimSpace(result.Output) != "wf-1/task/att-2" {
		t.Fatalf("execution identity output = %q (success=%v, error=%s)", result.Output, result.Success, result.Error)
	}
}

func TestCmdExecutor_UsesTaskWorkingDirAndIsolatedEnvironment(t *testing.T) {
	workingDir := t.TempDir()
	t.Setenv("NEXUSOPS_TEST_MODE", "server")
	exec := New("task", slog.New(slog.NewTextHandler(io.Discard, nil)))

	run := func(taskID, value string) types.TaskResult {
		return exec.Execute(context.Background(), orchestrator.TaskDef{
			ID:         taskID,
			WorkingDir: workingDir,
			Env:        map[string]string{"NEXUSOPS_TEST_MODE": value},
			Script:     `printf '%s|%s' "$PWD" "$NEXUSOPS_TEST_MODE"`,
		}, orchestrator.ExecutionContext{WorkflowID: "wf-1", AttemptID: "att-" + taskID}, make(chan types.ExecutionEvent, 8))
	}

	first := run("first", "one")
	second := run("second", "two")
	if !first.Success || strings.TrimSpace(first.Output) != workingDir+"|one" {
		t.Fatalf("first execution = %+v, want cwd/env %s|one", first, workingDir)
	}
	if !second.Success || strings.TrimSpace(second.Output) != workingDir+"|two" {
		t.Fatalf("second execution = %+v, want cwd/env %s|two", second, workingDir)
	}
	if got := os.Getenv("NEXUSOPS_TEST_MODE"); got != "server" {
		t.Fatalf("global environment = %q, want server", got)
	}
}

func TestCmdExecutor_TaskEnvCannotOverrideExecutionIdentity(t *testing.T) {
	exec := New("task", slog.New(slog.NewTextHandler(io.Discard, nil)))
	result := exec.Execute(context.Background(), orchestrator.TaskDef{
		ID: "task",
		Env: map[string]string{
			orchestrator.EnvWorkflowID: "user-workflow",
			orchestrator.EnvTaskID:     "user-task",
			orchestrator.EnvAttemptID:  "user-attempt",
		},
		Script: `printf '%s/%s/%s' "$NEXUSOPS_WORKFLOW_ID" "$NEXUSOPS_TASK_ID" "$NEXUSOPS_ATTEMPT_ID"`,
	}, orchestrator.ExecutionContext{WorkflowID: "wf-real", AttemptID: "att-real"}, make(chan types.ExecutionEvent, 8))
	if !result.Success || strings.TrimSpace(result.Output) != "wf-real/task/att-real" {
		t.Fatalf("execution identity output = %q (success=%v, error=%s)", result.Output, result.Success, result.Error)
	}
}

func TestCmdExecutor_UsesStandardShellWhenPathIsEmpty(t *testing.T) {
	t.Setenv("PATH", "")
	exec := New("task", slog.New(slog.NewTextHandler(io.Discard, nil)))
	result := exec.Execute(context.Background(), orchestrator.TaskDef{
		ID:     "task",
		Script: "printf 'shell-ok'",
	}, orchestrator.ExecutionContext{}, make(chan types.ExecutionEvent, 8))
	if !result.Success || strings.TrimSpace(result.Output) != "shell-ok" {
		t.Fatalf("execution with empty PATH = %+v, want successful standard-shell execution", result)
	}
}

func TestCmdExecutor_BoundsCapturedOutputAndIdentifiesEvents(t *testing.T) {
	events := make(chan types.ExecutionEvent, 128)
	exec := NewWithOptions("task", slog.New(slog.NewTextHandler(io.Discard, nil)), Options{MaxCapturedOutputBytes: 32})
	result := exec.Execute(context.Background(), orchestrator.TaskDef{
		ID:     "task",
		Script: "i=0; while [ $i -lt 16 ]; do printf 'line-%02d\\n' \"$i\"; i=$((i+1)); done",
	}, orchestrator.ExecutionContext{WorkflowID: "wf-1", AttemptID: "att-3"}, events)
	if !result.Success {
		t.Fatalf("Execute() = %+v, want success", result)
	}
	if !strings.Contains(result.Output, "[stdout capture truncated at 32 bytes]") {
		t.Fatalf("bounded output = %q, want truncation marker", result.Output)
	}

	close(events)
	seen := 0
	for event := range events {
		if event.AttemptID != "att-3" {
			t.Fatalf("event %+v has attempt id %q, want att-3", event, event.AttemptID)
		}
		seen++
	}
	if seen == 0 {
		t.Fatal("expected execution events")
	}
}

func TestDockerExecutor_UsesBoundedContainerArgumentsAndStreamsOutput(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "docker.log")
	t.Setenv("NEXUSOPS_FAKE_DOCKER_LOG", logPath)
	binary := writeFakeDocker(t, `
case "$1" in
run)
  printf '%s\n' "$*" >> "$NEXUSOPS_FAKE_DOCKER_LOG"
  printf 'container stdout\n'
  printf 'container stderr\n' >&2
  ;;
esac
`)
	events := make(chan types.ExecutionEvent, 16)
	exec := NewDocker("task", DockerConfig{
		Binary:                 binary,
		Network:                "none",
		MemoryLimit:            "128m",
		CPULimit:               0.5,
		PidsLimit:              32,
		WorkspaceHostPath:      "/tmp/workspace",
		WorkspaceMountPath:     "/workspace",
		WorkspaceReadOnly:      true,
		ReadOnlyRootFS:         true,
		TmpfsSize:              "16m",
		MaxCapturedOutputBytes: 128,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	result := exec.Execute(context.Background(), orchestrator.TaskDef{
		ID:         "task",
		Image:      "bash:5.2",
		WorkingDir: "/workspace/runbook",
		Env: map[string]string{
			"FOO":                     "bar",
			orchestrator.EnvAttemptID: "user-attempt",
		},
		Script: "printf hello",
	}, orchestrator.ExecutionContext{WorkflowID: "wf-1", AttemptID: "att-1"}, events)
	if !result.Success || strings.TrimSpace(result.Output) != "container stdout" {
		t.Fatalf("Docker Execute() = %+v, want successful stdout result", result)
	}
	data, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("read fake Docker log: %v", err)
	}
	args := string(data)
	for _, want := range []string{
		"run --rm --init --name nexusops-att-1",
		"--network none",
		"--cap-drop ALL",
		"--security-opt no-new-privileges:true",
		"--memory 128m",
		"--cpus 0.5",
		"--pids-limit 32",
		"--read-only",
		"--mount type=bind,src=/tmp/workspace,dst=/workspace,readonly",
		"--workdir /workspace/runbook",
		"--env FOO=bar",
		"--env NEXUSOPS_ATTEMPT_ID=att-1",
		"bash:5.2 bash -c printf hello",
	} {
		if !strings.Contains(args, want) {
			t.Fatalf("Docker args %q do not contain %q", args, want)
		}
	}
	if strings.Contains(args, "NEXUSOPS_ATTEMPT_ID=user-attempt") {
		t.Fatalf("Docker args %q allow task env to override execution identity", args)
	}
	seenStdout, seenStderr := false, false
	close(events)
	for event := range events {
		if event.AttemptID != "att-1" {
			t.Fatalf("Docker event %+v has attempt id %q, want att-1", event, event.AttemptID)
		}
		seenStdout = seenStdout || event.Kind == "stdout" && event.Content == "container stdout"
		seenStderr = seenStderr || event.Kind == "stderr" && event.Content == "container stderr"
	}
	if !seenStdout || !seenStderr {
		t.Fatalf("events do not retain stdout/stderr separation: stdout=%v stderr=%v", seenStdout, seenStderr)
	}
}

func TestDockerExecutor_BoundsCapturedOutput(t *testing.T) {
	binary := writeFakeDocker(t, `
case "$1" in
run) printf '0123456789abcdef\n' ;;
esac
`)
	result := NewDocker("task", DockerConfig{
		Binary: binary, Network: "none", MaxCapturedOutputBytes: 8,
	}, slog.New(slog.NewTextHandler(io.Discard, nil))).Execute(context.Background(), orchestrator.TaskDef{
		ID: "task", Image: "bash:5.2", Script: "printf ignored",
	}, orchestrator.ExecutionContext{AttemptID: "att-output"}, make(chan types.ExecutionEvent, 8))
	if !result.Success {
		t.Fatalf("Docker Execute() = %+v, want success", result)
	}
	if !strings.Contains(result.Output, "[stdout capture truncated at 8 bytes]") {
		t.Fatalf("bounded Docker output = %q, want truncation marker", result.Output)
	}
}

func TestDockerExecutor_CancelKillsAndRemovesContainer(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "docker.log")
	startedPath := filepath.Join(dir, "started")
	t.Setenv("NEXUSOPS_FAKE_DOCKER_LOG", logPath)
	binary := writeFakeDocker(t, `
case "$1" in
run)
  : > `+shellQuote(startedPath)+`
  printf '%s\n' "$*" >> "$NEXUSOPS_FAKE_DOCKER_LOG"
  sleep 30 & wait
  ;;
*)
  printf '%s\n' "$*" >> "$NEXUSOPS_FAKE_DOCKER_LOG"
  ;;
esac
`)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	resultCh := make(chan types.TaskResult, 1)
	go func() {
		resultCh <- NewDocker("task", DockerConfig{Binary: binary, Network: "none"}, slog.New(slog.NewTextHandler(io.Discard, nil))).Execute(ctx, orchestrator.TaskDef{
			ID: "task", Image: "bash:5.2", Script: "sleep 30",
		}, orchestrator.ExecutionContext{AttemptID: "att-cancel"}, make(chan types.ExecutionEvent, 8))
	}()
	waitForPIDFile(t, startedPath)
	cancel()
	select {
	case result := <-resultCh:
		if result.Success || result.FailureKind != types.TaskFailureCancelled {
			t.Fatalf("Docker cancellation result = %+v, want CANCELLED failure", result)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Docker Execute() did not return after cancellation")
	}
	data, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("read fake Docker log: %v", err)
	}
	for _, want := range []string{"kill --signal=KILL nexusops-att-cancel", "rm -f nexusops-att-cancel"} {
		if !strings.Contains(string(data), want) {
			t.Fatalf("Docker cleanup log %q does not contain %q", data, want)
		}
	}
}

// TestDockerExecutor_RealDaemonCancellationCleansContainer is opt-in because
// it requires a reachable Docker daemon and may pull an image. It validates
// the production cancellation path rather than the fake-CLI contract above.
func TestDockerExecutor_RealDaemonCancellationCleansContainer(t *testing.T) {
	if os.Getenv("NEXUSOPS_DOCKER_INTEGRATION") != "1" {
		t.Skip("set NEXUSOPS_DOCKER_INTEGRATION=1 to run against a real Docker daemon")
	}
	binary, err := exec.LookPath("docker")
	if err != nil {
		t.Skip("docker CLI is not installed")
	}
	image := os.Getenv("NEXUSOPS_DOCKER_TEST_IMAGE")
	if image == "" {
		image = "bash:5.2"
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	task := orchestrator.TaskDef{ID: "task", Image: image, Script: "printf 'ready\\n'; while :; do :; done"}
	execution := orchestrator.ExecutionContext{WorkflowID: "wf-real", AttemptID: "att-real-cancel"}
	events := make(chan types.ExecutionEvent, 32)
	resultCh := make(chan types.TaskResult, 1)
	go func() {
		resultCh <- NewDocker("task", DockerConfig{
			Binary: binary, Network: "none", MemoryLimit: "64m", CPULimit: 0.1, PidsLimit: 32,
			ReadOnlyRootFS: true, TmpfsSize: "16m",
		}, slog.New(slog.NewTextHandler(io.Discard, nil))).Execute(ctx, task, execution, events)
	}()

	readyDeadline := time.After(30 * time.Second)
	for {
		select {
		case event := <-events:
			if event.Kind == "stdout" && event.Content == "ready" {
				cancel()
				goto cancelled
			}
		case <-readyDeadline:
			t.Fatal("real Docker container did not emit ready")
		}
	}

cancelled:
	select {
	case result := <-resultCh:
		if result.Success || result.FailureKind != types.TaskFailureCancelled {
			t.Fatalf("Docker cancellation result = %+v, want CANCELLED failure", result)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("real Docker Execute() did not return after cancellation")
	}
	name := dockerContainerName(task.ID, execution)
	if err := exec.Command(binary, "container", "inspect", name).Run(); err == nil {
		t.Fatalf("container %q remains after cancellation", name)
	}
}

func writeFakeDocker(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "docker")
	script := "#!/bin/sh\nset -eu\n" + body
	if err := os.WriteFile(path, []byte(script), 0755); err != nil {
		t.Fatalf("write fake Docker: %v", err)
	}
	return path
}

func testCmdExecutorStopsChild(t *testing.T, newContext func() (context.Context, context.CancelFunc), explicitCancel bool) {
	t.Helper()
	pidFile := filepath.Join(t.TempDir(), "child.pid")
	ctx, cancel := newContext()
	defer cancel()

	exec := New("task", slog.New(slog.NewTextHandler(io.Discard, nil)))
	resultCh := make(chan types.TaskResult, 1)
	go func() {
		resultCh <- exec.Execute(ctx, orchestrator.TaskDef{
			ID: "task",
			Script: fmt.Sprintf(
				"sleep 30 & child=$!; printf '%%s' \"$child\" > %s; wait \"$child\"",
				shellQuote(pidFile),
			),
		}, orchestrator.ExecutionContext{}, make(chan types.ExecutionEvent, 32))
	}()

	pidText := waitForPIDFile(t, pidFile)
	pid, err := strconv.Atoi(strings.TrimSpace(pidText))
	if err != nil || pid <= 0 {
		t.Fatalf("invalid child pid %q: %v", pidText, err)
	}

	if explicitCancel {
		cancel()
	}

	select {
	case result := <-resultCh:
		if result.Success {
			t.Fatal("Execute() succeeded after context cancellation")
		}
		if !errors.Is(ctx.Err(), context.Canceled) && !errors.Is(ctx.Err(), context.DeadlineExceeded) {
			t.Fatalf("context did not finish as expected: %v", ctx.Err())
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Execute() did not return after context cancellation")
	}

	waitForChildExit(t, pid)
}

func shellQuote(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "'\\\\''") + "'"
}

func waitForPIDFile(t *testing.T, path string) string {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		data, err := os.ReadFile(path)
		if err == nil {
			return string(data)
		}
		if !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("ReadFile(%s) error: %v", path, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for child PID file %s", path)
	return ""
}

func waitForChildExit(t *testing.T, pid int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		err := syscall.Kill(pid, 0)
		if errors.Is(err, syscall.ESRCH) {
			return
		}
		if err != nil {
			t.Fatalf("check child process %d: %v", pid, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("child process %d still exists after executor returned", pid)
}
