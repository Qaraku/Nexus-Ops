package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/nexus-ops/nexus-ops/internal/config"
	"github.com/nexus-ops/nexus-ops/internal/executor"
	"github.com/nexus-ops/nexus-ops/internal/observability"
	"github.com/nexus-ops/nexus-ops/internal/orchestrator"
	"github.com/nexus-ops/nexus-ops/internal/repository"
	"github.com/nexus-ops/nexus-ops/internal/repository/inmemory"
	"github.com/nexus-ops/nexus-ops/pkg/types"
)

var testCfg = config.OrchestratorConfig{
	MaxConcurrentTasks:  5,
	WorkflowTimeout:     10 * time.Second,
	TaskTimeout:         10 * time.Second,
	SchedulerBufferSize: 100,
}

const testWorkflow = `
name: test-workflow
tasks:
  - id: step1
    script: "uptime"
  - id: step2
    script: "uptime"
    depends_on: [step1]
`

func TestEngine_SubmitAndComplete(t *testing.T) {
	logger := slog.Default()
	eng := New(testCfg, logger)

	id, err := eng.SubmitWorkflow(context.Background(), []byte(strings.ReplaceAll(testWorkflow, "\t", "  ")))
	if err != nil {
		t.Fatalf("SubmitWorkflow() error: %v", err)
	}
	if !strings.HasPrefix(id, "wf-") {
		t.Fatalf("unexpected workflow ID format: %s", id)
	}

	// Poll until completed (with timeout).
	deadline := time.After(5 * time.Second)
	for {
		snap, err := eng.GetStatus(id)
		if err != nil {
			t.Fatalf("GetStatus() error: %v", err)
		}
		if snap.Status == types.WorkflowSucceeded {
			if len(snap.Results) != 2 {
				t.Fatalf("expected 2 results, got %d", len(snap.Results))
			}
			return
		}
		if snap.Status == types.WorkflowFailed {
			t.Fatalf("workflow failed: %s", snap.Error)
		}
		select {
		case <-deadline:
			t.Fatalf("timed out waiting for workflow completion, status: %s", snap.Status)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func TestEngine_Subscribe(t *testing.T) {
	logger := slog.Default()
	eng := New(testCfg, logger)

	id, err := eng.SubmitWorkflow(context.Background(), []byte(strings.ReplaceAll(testWorkflow, "\t", "  ")))
	if err != nil {
		t.Fatalf("SubmitWorkflow() error: %v", err)
	}

	ch, cancel, err := eng.Subscribe(id)
	if err != nil {
		t.Fatalf("Subscribe() error: %v", err)
	}
	defer cancel()

	// Collect events until the channel closes.
	var events []types.ExecutionEvent
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for ev := range ch {
			events = append(events, ev)
		}
	}()

	wg.Wait()

	if len(events) == 0 {
		t.Fatal("expected at least 1 execution event via subscription")
	}
}

func TestEngine_GetStatus_NotFound(t *testing.T) {
	logger := slog.Default()
	eng := New(testCfg, logger)

	_, err := eng.GetStatus("nonexistent")
	if err == nil {
		t.Fatal("expected error for nonexistent workflow")
	}
}

func TestEngine_InvalidYAML(t *testing.T) {
	logger := slog.Default()
	eng := New(testCfg, logger)

	_, err := eng.SubmitWorkflow(context.Background(), []byte("not valid workflow"))
	if err == nil {
		t.Fatal("expected error for invalid workflow YAML")
	}
	if !errors.Is(err, ErrInvalidWorkflowDefinition) {
		t.Fatalf("SubmitWorkflow() error = %v, want ErrInvalidWorkflowDefinition", err)
	}
}

func TestEngine_ConfiguresGlobalTaskSlotsAndMetrics(t *testing.T) {
	cfg := testCfg
	cfg.MaxConcurrentTasks = 1
	cfg.MaxConcurrentTasksPerWorkflow = 1
	eng := NewWithStore(cfg, discardedLogger(), inmemory.New())
	defer shutdownEngineForTest(t, eng)
	metrics := observability.NewEngineMetrics()
	eng.SetMetrics(metrics)

	if snapshot := eng.globalTaskSlots.Snapshot(); snapshot.Capacity != 1 || snapshot.InUse != 0 || snapshot.Waiting != 0 {
		t.Fatalf("global task slots = %+v, want idle capacity 1", snapshot)
	}
	if got := metrics.GlobalTaskSlotsCapacity.Value(); got != 1 {
		t.Fatalf("global task slot capacity metric = %d, want 1", got)
	}
	if got := metrics.GlobalTaskSlotsInUse.Value(); got != 0 {
		t.Fatalf("global task slot in-use metric = %d, want 0", got)
	}
	if err := eng.globalTaskSlots.Acquire(context.Background(), "workflow-a"); err != nil {
		t.Fatalf("Acquire() error: %v", err)
	}
	if got := metrics.GlobalTaskSlotsInUse.Value(); got != 1 {
		t.Fatalf("global task slot in-use metric after acquire = %d, want 1", got)
	}
	waitingCtx, waitingCancel := context.WithCancel(context.Background())
	waitResult := make(chan error, 1)
	go func() { waitResult <- eng.globalTaskSlots.Acquire(waitingCtx, "workflow-b") }()
	waitForGlobalSlotMetric(t, metrics, "waiting", 1)
	waitingCancel()
	if err := <-waitResult; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled slot Acquire() error = %v, want context.Canceled", err)
	}
	waitForGlobalSlotMetric(t, metrics, "waiting", 0)
	eng.globalTaskSlots.Release()
	waitForGlobalSlotMetric(t, metrics, "in_use", 0)
}

func waitForGlobalSlotMetric(t *testing.T, metrics *observability.EngineMetrics, name string, want int64) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		var got int64
		switch name {
		case "waiting":
			got = metrics.GlobalTaskSlotsWaiting.Value()
		case "in_use":
			got = metrics.GlobalTaskSlotsInUse.Value()
		default:
			t.Fatalf("unknown slot metric %q", name)
		}
		if got == want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("global slot metric %s = %d, want %d", name, slotMetricValue(metrics, name), want)
}

func slotMetricValue(metrics *observability.EngineMetrics, name string) int64 {
	if name == "waiting" {
		return metrics.GlobalTaskSlotsWaiting.Value()
	}
	return metrics.GlobalTaskSlotsInUse.Value()
}

func TestEngine_DockerExecutorFreezesResolvedImageInDefinition(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "docker.log")
	t.Setenv("NEXUSOPS_FAKE_DOCKER_LOG", logPath)
	binary := writeEngineFakeDocker(t, `printf '%s\n' "$*" >> "$NEXUSOPS_FAKE_DOCKER_LOG"`)
	eng := NewWithStore(testCfg, discardedLogger(), inmemory.New(), WithExecutionConfig(config.ExecutionConfig{
		DefaultExecutor: types.TaskExecutorDocker,
		Docker: config.DockerExecutorConfig{
			Binary:       binary,
			DefaultImage: "bash:5.2",
			Network:      "none",
		},
	}))
	defer shutdownEngineForTest(t, eng)

	id, err := eng.SubmitWorkflow(context.Background(), []byte("name: docker\ntasks:\n  - id: task\n    script: \"printf docker\"\n"))
	if err != nil {
		t.Fatalf("SubmitWorkflow() error: %v", err)
	}
	waitForWorkflowStatus(t, eng, id, types.WorkflowSucceeded)
	definition, err := eng.GetWorkflowDefinition(context.Background(), id)
	if err != nil {
		t.Fatalf("GetWorkflowDefinition() error: %v", err)
	}
	if len(definition.Tasks) != 1 || definition.Tasks[0].Executor != types.TaskExecutorDocker || definition.Tasks[0].Image != "bash:5.2" {
		t.Fatalf("resolved execution snapshot = %+v, want Docker/bash:5.2", definition.Tasks)
	}
	data, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("read fake Docker invocation: %v", err)
	}
	if !strings.Contains(string(data), "bash:5.2 bash -c printf docker") {
		t.Fatalf("Docker invocation %q does not use frozen image and script", data)
	}
}

func TestTaskExecution_ResolvesWorkingDirSemantics(t *testing.T) {
	baseDir := t.TempDir()
	tests := []struct {
		name        string
		cfg         config.ExecutionConfig
		task        orchestrator.TaskDef
		baseDir     string
		wantDir     string
		wantErrText string
	}{
		{
			name:    "local-relative-to-workflow-base",
			task:    orchestrator.TaskDef{ID: "task", Script: "true", Executor: types.TaskExecutorLocal, WorkingDir: "runbook"},
			baseDir: baseDir,
			wantDir: filepath.Join(baseDir, "runbook"),
		},
		{
			name:        "local-relative-without-base",
			task:        orchestrator.TaskDef{ID: "task", Script: "true", Executor: types.TaskExecutorLocal, WorkingDir: "runbook"},
			wantErrText: "explicit workflow base directory",
		},
		{
			name:        "local-normalized-path-exceeds-storage-limit",
			task:        orchestrator.TaskDef{ID: "task", Script: "true", Executor: types.TaskExecutorLocal, WorkingDir: "0123456789"},
			baseDir:     "/" + strings.Repeat("a", 4090),
			wantErrText: "working_dir exceeds 4096 characters",
		},
		{
			name: "docker-relative-to-workspace",
			cfg: config.ExecutionConfig{Docker: config.DockerExecutorConfig{
				DefaultImage: "bash:5.2", WorkspaceHostPath: "/host/workspace", WorkspaceMountPath: "/workspace",
			}},
			task:    orchestrator.TaskDef{ID: "task", Script: "true", Executor: types.TaskExecutorDocker, Image: "bash:5.2", WorkingDir: "runbook"},
			wantDir: "/workspace/runbook",
		},
		{
			name:        "docker-relative-without-workspace",
			cfg:         config.ExecutionConfig{Docker: config.DockerExecutorConfig{DefaultImage: "bash:5.2"}},
			task:        orchestrator.TaskDef{ID: "task", Script: "true", Executor: types.TaskExecutorDocker, Image: "bash:5.2", WorkingDir: "runbook"},
			wantErrText: "requires a configured Docker workspace mount",
		},
		{
			name: "docker-relative-cannot-escape-workspace",
			cfg: config.ExecutionConfig{Docker: config.DockerExecutorConfig{
				DefaultImage: "bash:5.2", WorkspaceHostPath: "/host/workspace", WorkspaceMountPath: "/workspace",
			}},
			task:        orchestrator.TaskDef{ID: "task", Script: "true", Executor: types.TaskExecutorDocker, Image: "bash:5.2", WorkingDir: "../outside"},
			wantErrText: "must stay within the Docker workspace mount",
		},
		{
			name: "docker-absolute-overrides-workspace-default",
			cfg: config.ExecutionConfig{Docker: config.DockerExecutorConfig{
				DefaultImage: "bash:5.2", WorkspaceHostPath: "/host/workspace", WorkspaceMountPath: "/workspace",
			}},
			task:    orchestrator.TaskDef{ID: "task", Script: "true", Executor: types.TaskExecutorDocker, Image: "bash:5.2", WorkingDir: "/opt/runbook"},
			wantDir: "/opt/runbook",
		},
		{
			name:    "legacy-omitted-working-dir",
			task:    orchestrator.TaskDef{ID: "task", Script: "true", Executor: types.TaskExecutorLocal},
			wantDir: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			execution := newTaskExecution(discardedLogger())
			execution.configure(tt.cfg)
			if err := execution.registerBuiltinExecutors(); err != nil {
				t.Fatalf("registerBuiltinExecutors() error: %v", err)
			}
			dag, err := orchestrator.BuildDAG(orchestrator.WorkflowDef{Tasks: []orchestrator.TaskDef{tt.task}})
			if err != nil {
				t.Fatalf("BuildDAG() error: %v", err)
			}
			err = execution.resolve(dag, tt.baseDir)
			if tt.wantErrText != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErrText) {
					t.Fatalf("resolve() error = %v, want containing %q", err, tt.wantErrText)
				}
				return
			}
			if err != nil {
				t.Fatalf("resolve() error: %v", err)
			}
			if got := dag.Nodes["task"].Task.WorkingDir; got != tt.wantDir {
				t.Fatalf("working_dir = %q, want %q", got, tt.wantDir)
			}
		})
	}
}

func TestEngine_SubmitWorkflowPersistsTaskExecutionContext(t *testing.T) {
	baseDir := t.TempDir()
	store := inmemory.New()
	eng := NewWithStore(testCfg, discardedLogger(), store)
	defer shutdownEngineForTest(t, eng)

	workflow := []byte(`name: execution-context
tasks:
  - id: task
    executor: local
    working_dir: .
    env:
      MODE: persisted
    script: printf '%s|%s' "$PWD" "$MODE"
`)
	id, err := eng.SubmitWorkflowWithBaseDir(context.Background(), workflow, baseDir)
	if err != nil {
		t.Fatalf("SubmitWorkflowWithBaseDir() error: %v", err)
	}
	snapshot := waitForWorkflowStatus(t, eng, id, types.WorkflowSucceeded)
	if got := strings.TrimSpace(snapshot.Tasks[0].Output); got != baseDir+"|persisted" {
		t.Fatalf("task output = %q, want %q", got, baseDir+"|persisted")
	}

	definition, err := store.GetWorkflowDefinition(context.Background(), id)
	if err != nil {
		t.Fatalf("GetWorkflowDefinition() error: %v", err)
	}
	if len(definition.Tasks) != 1 || definition.Tasks[0].WorkingDir != baseDir || definition.Tasks[0].Env["MODE"] != "persisted" {
		t.Fatalf("persisted execution context = %+v", definition.Tasks)
	}
	recoveredDAG, err := dagFromDefinition(definition)
	if err != nil {
		t.Fatalf("dagFromDefinition() error: %v", err)
	}
	recoveredTask := recoveredDAG.Nodes["task"].Task
	if recoveredTask.WorkingDir != baseDir || recoveredTask.Env["MODE"] != "persisted" {
		t.Fatalf("recovered execution context = %+v", recoveredTask)
	}
}

func writeEngineFakeDocker(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "docker")
	if err := os.WriteFile(path, []byte("#!/bin/sh\nset -eu\n"+body+"\n"), 0755); err != nil {
		t.Fatalf("write fake Docker: %v", err)
	}
	return path
}

func TestEngine_ConcurrentSubmitRetriesInitialTransaction(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	eng := New(testCfg, logger)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := eng.Shutdown(ctx); err != nil {
			t.Errorf("Shutdown() error: %v", err)
		}
	}()

	const submissions = 32
	start := make(chan struct{})
	type submitResult struct {
		id  string
		err error
	}
	results := make(chan submitResult, submissions)
	workflow := []byte("name: concurrent\ntasks:\n  - id: task\n    script: \"true\"\n")

	var wg sync.WaitGroup
	for range submissions {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			id, err := eng.SubmitWorkflow(context.Background(), workflow)
			results <- submitResult{id: id, err: err}
		}()
	}
	close(start)
	wg.Wait()
	close(results)

	ids := make([]string, 0, submissions)
	seen := make(map[string]struct{}, submissions)
	for result := range results {
		if result.err != nil {
			t.Fatalf("concurrent SubmitWorkflow() error: %v", result.err)
		}
		if result.id == "" {
			t.Fatal("SubmitWorkflow() returned an empty workflow ID")
		}
		if _, exists := seen[result.id]; exists {
			t.Fatalf("duplicate workflow ID: %s", result.id)
		}
		seen[result.id] = struct{}{}
		ids = append(ids, result.id)
	}

	for _, id := range ids {
		snapshot := waitForWorkflowStatus(t, eng, id, types.WorkflowSucceeded)
		if len(snapshot.Tasks) != 1 || snapshot.Tasks[0].Status != types.TaskSucceeded {
			t.Fatalf("workflow %s has incomplete initial task state: %+v", id, snapshot.Tasks)
		}
	}
}

func TestEngine_InitialPersistenceFailureDoesNotExecuteScript(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "initial-persist-side-effect")
	store := &faultStore{Store: inmemory.New(), failInitialSave: true}
	eng := NewWithStore(testCfg, discardedLogger(), store)

	_, err := eng.SubmitWorkflow(context.Background(), markerWorkflow(marker))
	if err == nil {
		t.Fatal("SubmitWorkflow() error = nil, want initial persistence failure")
	}
	assertFileAbsent(t, marker)
}

func TestEngine_RunningTransitionFailureDoesNotExecuteScript(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "running-transition-side-effect")
	store := &faultStore{Store: inmemory.New(), failRunningTransition: true}
	eng := NewWithStore(testCfg, discardedLogger(), store)

	id, err := eng.SubmitWorkflow(context.Background(), countingMarkerWorkflow(marker))
	if err == nil {
		t.Fatal("SubmitWorkflow() error = nil, want RUNNING transition failure")
	}
	if id == "" {
		t.Fatal("SubmitWorkflow() returned empty ID after durable initial persistence")
	}

	snapshot := waitForWorkflowStatus(t, eng, id, types.WorkflowFailed)
	if snapshot.Workflow.Error == "" {
		t.Fatal("failed workflow should retain a startup error")
	}
	assertFileAbsent(t, marker)
}

func TestEngine_TaskStartGateFailureDoesNotExecuteScript(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "task-start-side-effect")
	downstreamMarker := filepath.Join(t.TempDir(), "downstream-side-effect")
	store := &faultStore{Store: inmemory.New(), failTaskStartTransition: true}
	eng := NewWithStore(testCfg, discardedLogger(), store)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = eng.Shutdown(ctx)
	}()

	id, err := eng.SubmitWorkflow(context.Background(), workflowWithDependentScripts(
		"touch "+shellQuote(marker),
		"touch "+shellQuote(downstreamMarker),
	))
	if err != nil {
		t.Fatalf("SubmitWorkflow() error: %v", err)
	}

	snapshot := waitForWorkflowStatus(t, eng, id, types.WorkflowFailed)
	if len(snapshot.Tasks) != 2 || snapshot.Tasks[0].Status != types.TaskPending || snapshot.Tasks[1].Status != types.TaskFailed {
		t.Fatalf("task start gate failure was not persisted: %+v", snapshot.Tasks)
	}
	assertFileAbsent(t, marker)
	assertFileAbsent(t, downstreamMarker)
}

func TestEngine_CompletionPersistenceFailureConvergesToFailed(t *testing.T) {
	store := &faultStore{Store: inmemory.New(), failCompletedTransition: true}
	eng := NewWithStore(testCfg, discardedLogger(), store)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = eng.Shutdown(ctx)
	}()

	id, err := eng.SubmitWorkflow(context.Background(), workflowWithScript("true"))
	if err != nil {
		t.Fatalf("SubmitWorkflow() error: %v", err)
	}

	snapshot := waitForWorkflowStatus(t, eng, id, types.WorkflowFailed)
	if !strings.Contains(snapshot.Workflow.Error, "persist workflow completed state") {
		t.Fatalf("workflow failure does not explain completion persistence error: %q", snapshot.Workflow.Error)
	}
}

func TestEngine_CancelWorkflowStopsLocalProcessGroup(t *testing.T) {
	dir := t.TempDir()
	childPIDFile := filepath.Join(dir, "child.pid")
	workflow := workflowWithScript(fmt.Sprintf(
		"sleep 30 & child=$!; printf '%%s' \"$child\" > %s; wait \"$child\"",
		shellQuote(childPIDFile),
	))

	eng := New(testCfg, discardedLogger())
	defer shutdownEngineForTest(t, eng)
	id, err := eng.SubmitWorkflow(context.Background(), workflow)
	if err != nil {
		t.Fatalf("SubmitWorkflow() error: %v", err)
	}

	pidText := waitForFile(t, childPIDFile)
	pid, err := strconv.Atoi(strings.TrimSpace(pidText))
	if err != nil || pid <= 0 {
		t.Fatalf("invalid child pid %q: %v", pidText, err)
	}

	cancelStatus, err := eng.CancelWorkflow(context.Background(), id)
	if err != nil {
		t.Fatalf("CancelWorkflow() error: %v", err)
	}
	if cancelStatus != types.WorkflowCancelled {
		t.Fatalf("CancelWorkflow() status = %s, want %s", cancelStatus, types.WorkflowCancelled)
	}
	waitForWorkflowStatus(t, eng, id, types.WorkflowCancelled)
	waitForTaskStatus(t, eng, id, types.TaskCancelled)
	waitForProcessExit(t, pid)

	attempts, err := eng.ListTaskAttempts(context.Background(), id, "task")
	if err != nil || len(attempts) != 1 || attempts[0].Status != types.TaskAttemptCancelled {
		t.Fatalf("cancelled local attempts = %+v, %v", attempts, err)
	}
	cancelStatus, err = eng.CancelWorkflow(context.Background(), id)
	if err != nil {
		t.Fatalf("second CancelWorkflow() error: %v", err)
	}
	if cancelStatus != types.WorkflowCancelled {
		t.Fatalf("second CancelWorkflow() status = %s, want %s", cancelStatus, types.WorkflowCancelled)
	}
}

func TestEngine_CancelWorkflowStopsDockerContainer(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "docker.log")
	startedPath := filepath.Join(dir, "started")
	t.Setenv("NEXUSOPS_FAKE_DOCKER_LOG", logPath)
	binary := writeEngineFakeDocker(t, `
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
	eng := NewWithStore(testCfg, discardedLogger(), inmemory.New(), WithExecutionConfig(config.ExecutionConfig{
		Docker: config.DockerExecutorConfig{Binary: binary, DefaultImage: "bash:5.2", Network: "none"},
	}))
	defer shutdownEngineForTest(t, eng)

	id, err := eng.SubmitWorkflow(context.Background(), []byte(`
name: docker-cancel
tasks:
  - id: task
    executor: docker
    image: bash:5.2
    script: "sleep 30"
`))
	if err != nil {
		t.Fatalf("SubmitWorkflow() error: %v", err)
	}
	waitForFile(t, startedPath)
	if _, err := eng.CancelWorkflow(context.Background(), id); err != nil {
		t.Fatalf("CancelWorkflow() error: %v", err)
	}
	waitForWorkflowStatus(t, eng, id, types.WorkflowCancelled)
	waitForTaskStatus(t, eng, id, types.TaskCancelled)

	data, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("read fake Docker log: %v", err)
	}
	for _, want := range []string{"kill --signal=KILL nexusops-", "rm -f nexusops-"} {
		if !strings.Contains(string(data), want) {
			t.Fatalf("Docker cleanup log %q does not contain %q", data, want)
		}
	}
}

// TestEngine_RealDockerCancelWorkflowCleansContainer is opt-in because it
// requires access to a real Docker daemon and a locally available Bash image.
func TestEngine_RealDockerCancelWorkflowCleansContainer(t *testing.T) {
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
	eng := NewWithStore(testCfg, discardedLogger(), inmemory.New(), WithExecutionConfig(config.ExecutionConfig{
		Docker: config.DockerExecutorConfig{
			Binary: binary, DefaultImage: image, Network: "none", MemoryLimit: "64m", CPULimit: 0.1, PidsLimit: 32,
			ReadOnlyRootFS: true, TmpfsSize: "16m",
		},
	}))
	defer shutdownEngineForTest(t, eng)

	workflow := []byte(fmt.Sprintf(`
name: real-docker-cancel
tasks:
  - id: task
    executor: docker
    image: %q
    script: "sleep 1; printf 'ready\\n'; while :; do sleep 1; done"
`, image))
	id, err := eng.SubmitWorkflow(context.Background(), workflow)
	if err != nil {
		t.Fatalf("SubmitWorkflow() error: %v", err)
	}
	events, unsubscribe, err := eng.Subscribe(id)
	if err != nil {
		t.Fatalf("Subscribe() error: %v", err)
	}
	defer unsubscribe()

	attemptID := ""
	deadline := time.After(30 * time.Second)
	for attemptID == "" {
		select {
		case event, ok := <-events:
			if !ok {
				t.Fatal("event stream closed before Docker task became ready")
			}
			if event.Kind == "stdout" && event.Content == "ready" {
				attemptID = event.AttemptID
			}
		case <-deadline:
			t.Fatal("real Docker workflow did not emit ready")
		}
	}

	if _, err := eng.CancelWorkflow(context.Background(), id); err != nil {
		t.Fatalf("CancelWorkflow() error: %v", err)
	}
	waitForWorkflowStatus(t, eng, id, types.WorkflowCancelled)
	waitForTaskStatus(t, eng, id, types.TaskCancelled)
	attempts, err := eng.ListTaskAttempts(context.Background(), id, "task")
	if err != nil || len(attempts) != 1 || attempts[0].Status != types.TaskAttemptCancelled {
		t.Fatalf("real Docker cancelled attempts = %+v, %v", attempts, err)
	}

	containerName := "nexusops-" + strings.ToLower(attemptID)
	if err := exec.Command(binary, "container", "inspect", containerName).Run(); err == nil {
		t.Fatalf("container %q remains after workflow cancellation", containerName)
	}
}

func TestEngine_CancelWorkflowRetryConvergesAfterTaskQueryFailure(t *testing.T) {
	base := inmemory.New()
	store := &cancelFaultStore{Store: base, failTaskQueries: 1}
	eng := NewWithStore(testCfg, discardedLogger(), store)
	defer shutdownEngineForTest(t, eng)
	seedCancellationWorkflow(t, base, "wf-query-failure", map[string]types.TaskStatus{
		"retry": types.TaskWaitingRetry,
	})

	got, err := eng.CancelWorkflow(context.Background(), "wf-query-failure")
	if err == nil || !strings.Contains(err.Error(), "injected cancel task query failure") {
		t.Fatalf("first CancelWorkflow() = (%s, %v), want post-transition query failure", got, err)
	}
	if got != types.WorkflowCancelled {
		t.Fatalf("first CancelWorkflow() status = %s, want %s", got, types.WorkflowCancelled)
	}
	assertCancellationSnapshot(t, base, "wf-query-failure", types.WorkflowCancelled, map[string]types.TaskStatus{
		"retry": types.TaskWaitingRetry,
	})

	got, err = eng.CancelWorkflow(context.Background(), "wf-query-failure")
	if err != nil || got != types.WorkflowCancelled {
		t.Fatalf("second CancelWorkflow() = (%s, %v), want CANCELLED success", got, err)
	}
	assertCancellationSnapshot(t, base, "wf-query-failure", types.WorkflowCancelled, map[string]types.TaskStatus{
		"retry": types.TaskCancelled,
	})
}

func TestEngine_CancelWorkflowRetryConvergesAfterPartialTaskFailure(t *testing.T) {
	base := inmemory.New()
	store := &cancelFaultStore{
		Store:                 base,
		failCancelTransitions: map[string]int{"task-b": 1},
	}
	eng := NewWithStore(testCfg, discardedLogger(), store)
	defer shutdownEngineForTest(t, eng)
	seedCancellationWorkflow(t, base, "wf-partial-failure", map[string]types.TaskStatus{
		"task-a": types.TaskPending,
		"task-b": types.TaskWaitingRetry,
	})

	got, err := eng.CancelWorkflow(context.Background(), "wf-partial-failure")
	if err == nil || !strings.Contains(err.Error(), "injected cancel task transition failure") {
		t.Fatalf("first CancelWorkflow() = (%s, %v), want partial task failure", got, err)
	}
	assertCancellationSnapshot(t, base, "wf-partial-failure", types.WorkflowCancelled, map[string]types.TaskStatus{
		"task-a": types.TaskCancelled,
		"task-b": types.TaskWaitingRetry,
	})

	got, err = eng.CancelWorkflow(context.Background(), "wf-partial-failure")
	if err != nil || got != types.WorkflowCancelled {
		t.Fatalf("second CancelWorkflow() = (%s, %v), want CANCELLED success", got, err)
	}
	assertCancellationSnapshot(t, base, "wf-partial-failure", types.WorkflowCancelled, map[string]types.TaskStatus{
		"task-a": types.TaskCancelled,
		"task-b": types.TaskCancelled,
	})
}

func TestEngine_CancelWorkflowRetriesVersionConflict(t *testing.T) {
	for _, tt := range []struct {
		name            string
		conflicts       int
		firstCallErrors bool
	}{
		{name: "transient conflict", conflicts: 1},
		{name: "retry budget exhausted then repeated cancel", conflicts: stateTransitionMaxAttempts, firstCallErrors: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			base := inmemory.New()
			store := &cancelFaultStore{
				Store:                     base,
				conflictCancelTransitions: map[string]int{"task": tt.conflicts},
			}
			eng := NewWithStore(testCfg, discardedLogger(), store)
			defer shutdownEngineForTest(t, eng)
			workflowID := "wf-version-conflict-" + strings.ReplaceAll(tt.name, " ", "-")
			seedCancellationWorkflow(t, base, workflowID, map[string]types.TaskStatus{
				"task": types.TaskPending,
			})

			got, err := eng.CancelWorkflow(context.Background(), workflowID)
			if tt.firstCallErrors {
				if got != types.WorkflowCancelled || !errors.Is(err, repository.ErrVersionConflict) {
					t.Fatalf("first CancelWorkflow() = (%s, %v), want CANCELLED/version conflict", got, err)
				}
				assertCancellationSnapshot(t, base, workflowID, types.WorkflowCancelled, map[string]types.TaskStatus{
					"task": types.TaskPending,
				})
				got, err = eng.CancelWorkflow(context.Background(), workflowID)
			}
			if err != nil || got != types.WorkflowCancelled {
				t.Fatalf("converged CancelWorkflow() = (%s, %v), want CANCELLED success", got, err)
			}
			assertCancellationSnapshot(t, base, workflowID, types.WorkflowCancelled, map[string]types.TaskStatus{
				"task": types.TaskCancelled,
			})
		})
	}
}

func TestEngine_CancelTerminalWorkflowIsIdempotent(t *testing.T) {
	for _, workflowStatus := range []types.WorkflowStatus{
		types.WorkflowSucceeded,
		types.WorkflowFailed,
		types.WorkflowCancelled,
	} {
		t.Run(string(workflowStatus), func(t *testing.T) {
			store := inmemory.New()
			eng := NewWithStore(testCfg, discardedLogger(), store)
			defer shutdownEngineForTest(t, eng)
			workflowID := "wf-terminal-" + strings.ToLower(string(workflowStatus))
			now := time.Now().UTC()
			if err := store.SaveWorkflow(context.Background(), repository.Workflow{
				WorkflowID: workflowID, Status: workflowStatus, Version: 1,
				SubmittedAt: now, CreatedAt: now, UpdatedAt: now,
			}); err != nil {
				t.Fatalf("SaveWorkflow() error: %v", err)
			}

			got, err := eng.CancelWorkflow(context.Background(), workflowID)
			if err != nil {
				t.Fatalf("CancelWorkflow() error: %v", err)
			}
			if got != workflowStatus {
				t.Fatalf("CancelWorkflow() status = %s, want %s", got, workflowStatus)
			}
			persisted, err := store.GetWorkflow(context.Background(), workflowID)
			if err != nil || persisted.Status != workflowStatus {
				t.Fatalf("persisted workflow = %+v, %v; want status %s", persisted, err, workflowStatus)
			}
		})
	}
}

func TestEngine_ShutdownCancelsWorkflowAndProcessGroup(t *testing.T) {
	dir := t.TempDir()
	childPIDFile := filepath.Join(dir, "child.pid")
	workflow := workflowWithScript(fmt.Sprintf(
		"sleep 30 & child=$!; printf '%%s' \"$child\" > %s; wait \"$child\"",
		shellQuote(childPIDFile),
	))

	eng := New(testCfg, discardedLogger())
	id, err := eng.SubmitWorkflow(context.Background(), workflow)
	if err != nil {
		t.Fatalf("SubmitWorkflow() error: %v", err)
	}

	pidText := waitForFile(t, childPIDFile)
	pid, err := strconv.Atoi(strings.TrimSpace(pidText))
	if err != nil || pid <= 0 {
		t.Fatalf("invalid child pid %q: %v", pidText, err)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := eng.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("Shutdown() error: %v", err)
	}
	if err := eng.Shutdown(context.Background()); err != nil {
		t.Fatalf("second Shutdown() error: %v", err)
	}

	waitForWorkflowStatus(t, eng, id, types.WorkflowCancelled)
	waitForProcessExit(t, pid)

	_, err = eng.SubmitWorkflow(context.Background(), workflowWithScript("true"))
	if !errors.Is(err, ErrShuttingDown) {
		t.Fatalf("SubmitWorkflow() after shutdown error = %v, want ErrShuttingDown", err)
	}
}

func TestEngine_ShutdownHonorsDeadlineForUncooperativeExecutor(t *testing.T) {
	eng := New(testCfg, discardedLogger())
	started := make(chan struct{})
	release := make(chan struct{})
	eng.scheduler = orchestrator.NewScheduler(
		1,
		testCfg.WorkflowTimeout,
		testCfg.TaskTimeout,
		func(_ context.Context, task orchestrator.TaskDef, _ orchestrator.ExecutionContext, _ chan<- types.ExecutionEvent) types.TaskResult {
			close(started)
			<-release // 故意忽略 context，验证 Engine 的等待 deadline 不会无限阻塞。
			return types.TaskResult{ExecutorID: task.ID, TaskID: task.ID, Success: true}
		},
		discardedLogger(),
	)

	id, err := eng.SubmitWorkflow(context.Background(), workflowWithScript("true"))
	if err != nil {
		t.Fatalf("SubmitWorkflow() error: %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("uncooperative executor did not start")
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := eng.Shutdown(shutdownCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown() error = %v, want context deadline exceeded", err)
	}

	close(release)
	finishCtx, finishCancel := context.WithTimeout(context.Background(), time.Second)
	defer finishCancel()
	if err := eng.Shutdown(finishCtx); err != nil {
		t.Fatalf("Shutdown() after release error: %v", err)
	}
	waitForWorkflowStatus(t, eng, id, types.WorkflowCancelled)
}

func TestEngine_TaskAttemptPersistsExitOutcomeAndLogs(t *testing.T) {
	store := inmemory.New()
	eng := NewWithStore(testCfg, discardedLogger(), store)
	defer shutdownEngineForTest(t, eng)

	id, err := eng.SubmitWorkflow(context.Background(), workflowWithScript("printf 'out\\n'; printf 'err\\n' >&2; exit 7"))
	if err != nil {
		t.Fatalf("SubmitWorkflow() error: %v", err)
	}
	waitForWorkflowStatus(t, eng, id, types.WorkflowFailed)

	attempts, err := store.ListTaskAttempts(context.Background(), id, "task")
	if err != nil {
		t.Fatalf("ListTaskAttempts() error: %v", err)
	}
	if len(attempts) != 1 {
		t.Fatalf("attempt count = %d, want 1", len(attempts))
	}
	attempt := attempts[0]
	if attempt.Status != types.TaskAttemptFailed || attempt.FailureKind != types.TaskFailureExitNonZero {
		t.Fatalf("attempt outcome = (%s, %s), want (FAILED, EXIT_NON_ZERO)", attempt.Status, attempt.FailureKind)
	}
	if attempt.ExitCode == nil || *attempt.ExitCode != 7 {
		t.Fatalf("attempt exit code = %v, want 7", attempt.ExitCode)
	}
	if attempt.StartedAt == nil || attempt.FinishedAt == nil {
		t.Fatalf("attempt timestamps missing: %+v", attempt)
	}
	if attempt.EngineInstanceID != eng.InstanceID() || attempt.LogReference == "" {
		t.Fatalf("attempt execution identity/log reference missing: %+v", attempt)
	}

	logs, err := store.ListTaskAttemptLogs(context.Background(), attempt.AttemptID, 20)
	if err != nil {
		t.Fatalf("ListTaskAttemptLogs() error: %v", err)
	}
	var hasStdout, hasStderr bool
	for _, log := range logs {
		if log.AttemptID != attempt.AttemptID {
			t.Fatalf("log attempt id = %q, want %q", log.AttemptID, attempt.AttemptID)
		}
		hasStdout = hasStdout || log.Kind == "stdout"
		hasStderr = hasStderr || log.Kind == "stderr"
	}
	if !hasStdout || !hasStderr {
		t.Fatalf("attempt logs must retain stdout and stderr: %+v", logs)
	}
}

func TestEngine_BoundsAttemptLogsAndCapturedOutput(t *testing.T) {
	store := inmemory.New()
	eng := NewWithStore(testCfg, discardedLogger(), store, WithExecutionConfig(config.ExecutionConfig{
		MaxCapturedOutputBytes: 10,
		MaxLogBytesPerAttempt:  32,
	}))
	defer shutdownEngineForTest(t, eng)

	script := `i=0; while [ "$i" -lt 20 ]; do printf 'line-%02d\n' "$i"; i=$((i+1)); done`
	id, err := eng.SubmitWorkflow(context.Background(), workflowWithScript(script))
	if err != nil {
		t.Fatalf("SubmitWorkflow() error: %v", err)
	}
	waitForWorkflowStatus(t, eng, id, types.WorkflowSucceeded)

	attempts, err := store.ListTaskAttempts(context.Background(), id, "task")
	if err != nil || len(attempts) != 1 {
		t.Fatalf("attempts = %+v, %v; want one attempt", attempts, err)
	}
	attempt := attempts[0]
	if !strings.Contains(attempt.Output, "[stdout capture truncated at 10 bytes]") {
		t.Fatalf("attempt output = %q, want capture truncation marker", attempt.Output)
	}

	logs, err := store.ListTaskAttemptLogs(context.Background(), attempt.AttemptID, 100)
	if err != nil {
		t.Fatalf("ListTaskAttemptLogs() error: %v", err)
	}
	var outputBytes int
	var hasStart, hasFinish, truncated bool
	stdout := make([]string, 0)
	for _, log := range logs {
		if log.AttemptID != attempt.AttemptID {
			t.Fatalf("log %+v is not associated with attempt %s", log, attempt.AttemptID)
		}
		switch log.Kind {
		case "start":
			hasStart = true
		case "finish":
			hasFinish = true
		case "log_truncated":
			truncated = true
		case "stdout", "stderr":
			outputBytes += len(log.Content)
			if log.Kind == "stdout" {
				stdout = append(stdout, log.Content)
			}
		}
	}
	if !hasStart || !hasFinish {
		t.Fatalf("structured lifecycle logs must survive output retention: %+v", logs)
	}
	if !truncated {
		t.Fatalf("logs = %+v, want one log_truncated marker", logs)
	}
	if outputBytes > 32 {
		t.Fatalf("persisted stdout/stderr bytes = %d, want <= 32", outputBytes)
	}
	for _, want := range []string{"line-00", "line-01", "line-18", "line-19"} {
		if !slices.Contains(stdout, want) {
			t.Fatalf("stdout logs = %v, want retained head/tail line %q", stdout, want)
		}
	}
	if slices.Contains(stdout, "line-10") {
		t.Fatalf("stdout logs = %v, middle output should have been omitted", stdout)
	}
}

func TestEngine_CancelAtFinalLaunchGatePersistsCancellation(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "launch-gate-cancel-side-effect")
	store := &launchGateCancelStore{Store: inmemory.New(), entered: make(chan struct{})}
	eng := NewWithStore(testCfg, discardedLogger(), store)
	defer shutdownEngineForTest(t, eng)

	id, err := eng.SubmitWorkflow(context.Background(), countingMarkerWorkflow(marker))
	if err != nil {
		t.Fatalf("SubmitWorkflow() error: %v", err)
	}
	select {
	case <-store.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for final launch gate")
	}

	workflowStatus, err := eng.CancelWorkflow(context.Background(), id)
	if err != nil || workflowStatus != types.WorkflowCancelled {
		t.Fatalf("CancelWorkflow() = (%s, %v), want CANCELLED success", workflowStatus, err)
	}
	waitForWorkflowStatus(t, eng, id, types.WorkflowCancelled)
	waitForTaskStatus(t, eng, id, types.TaskCancelled)
	assertFileAbsent(t, marker)

	attempts, err := store.ListTaskAttempts(context.Background(), id, "task")
	if err != nil {
		t.Fatalf("ListTaskAttempts() error: %v", err)
	}
	if len(attempts) != 1 || attempts[0].Status != types.TaskAttemptCancelled || attempts[0].FailureKind != types.TaskFailureCancelled {
		t.Fatalf("attempt after launch-gate cancel = %+v, want CANCELLED/CANCELLED", attempts)
	}
}

func TestEngine_FinalLaunchGatePersistenceFailureRemainsPersistenceFailure(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "launch-gate-persistence-side-effect")
	store := &faultStore{Store: inmemory.New(), failAttemptLaunch: true}
	eng := NewWithStore(testCfg, discardedLogger(), store)
	defer shutdownEngineForTest(t, eng)

	id, err := eng.SubmitWorkflow(context.Background(), countingMarkerWorkflow(marker))
	if err != nil {
		t.Fatalf("SubmitWorkflow() error: %v", err)
	}
	waitForWorkflowStatus(t, eng, id, types.WorkflowFailed)
	waitForTaskStatus(t, eng, id, types.TaskFailed)
	assertFileAbsent(t, marker)

	attempts, err := store.ListTaskAttempts(context.Background(), id, "task")
	if err != nil {
		t.Fatalf("ListTaskAttempts() error: %v", err)
	}
	if len(attempts) != 1 || attempts[0].Status != types.TaskAttemptPersistenceFailed || attempts[0].FailureKind != types.TaskFailureStatePersistence {
		t.Fatalf("attempt after launch-gate persistence failure = %+v", attempts)
	}
}

func TestEngine_AttemptCreationFailureDoesNotExecuteScript(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "attempt-create-side-effect")
	store := &faultStore{Store: inmemory.New(), failCreateAttempt: true}
	eng := NewWithStore(testCfg, discardedLogger(), store)
	defer shutdownEngineForTest(t, eng)

	id, err := eng.SubmitWorkflow(context.Background(), countingMarkerWorkflow(marker))
	if err != nil {
		t.Fatalf("SubmitWorkflow() error: %v", err)
	}
	waitForWorkflowStatus(t, eng, id, types.WorkflowFailed)
	assertFileAbsent(t, marker)
	attempts, err := store.ListTaskAttempts(context.Background(), id, "task")
	if err != nil {
		t.Fatalf("ListTaskAttempts() error: %v", err)
	}
	if len(attempts) != 0 {
		t.Fatalf("attempt creation failure left attempts: %+v", attempts)
	}
}

func TestEngine_ResultPersistenceFailureMarksAttemptWithoutRerun(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "result-persist-side-effect")
	store := &faultStore{Store: inmemory.New(), failAttemptResult: true}
	eng := NewWithStore(testCfg, discardedLogger(), store)
	defer shutdownEngineForTest(t, eng)

	id, err := eng.SubmitWorkflow(context.Background(), countingMarkerWorkflow(marker))
	if err != nil {
		t.Fatalf("SubmitWorkflow() error: %v", err)
	}
	waitForWorkflowStatus(t, eng, id, types.WorkflowFailed)
	if got := countFileLines(t, marker); got != 1 {
		t.Fatalf("script executions = %d, want 1", got)
	}
	attempts, err := store.ListTaskAttempts(context.Background(), id, "task")
	if err != nil {
		t.Fatalf("ListTaskAttempts() error: %v", err)
	}
	if len(attempts) != 1 || attempts[0].Status != types.TaskAttemptPersistenceFailed || attempts[0].FailureKind != types.TaskFailureStatePersistence {
		t.Fatalf("attempt after result persistence failure = %+v", attempts)
	}
}

func TestEngine_TaskAttemptClassifiesStartFailureAndTimeout(t *testing.T) {
	startMarker := filepath.Join(t.TempDir(), "start-failure-side-effect")
	startStore := inmemory.New()
	startEngine := NewWithStore(testCfg, discardedLogger(), startStore)
	startEngine.scheduler = orchestrator.NewScheduler(
		1,
		testCfg.WorkflowTimeout,
		testCfg.TaskTimeout,
		func(_ context.Context, task orchestrator.TaskDef, _ orchestrator.ExecutionContext, _ chan<- types.ExecutionEvent) types.TaskResult {
			return types.TaskResult{TaskID: task.ID, ExecutorID: task.ID, Error: "injected process start failure", FailureKind: types.TaskFailureStart}
		},
		discardedLogger(),
	)
	id, err := startEngine.SubmitWorkflow(context.Background(), markerWorkflow(startMarker))
	if err != nil {
		t.Fatalf("SubmitWorkflow() start failure error: %v", err)
	}
	waitForWorkflowStatus(t, startEngine, id, types.WorkflowFailed)
	assertFileAbsent(t, startMarker)
	startAttempts, err := startStore.ListTaskAttempts(context.Background(), id, "task")
	if err != nil {
		t.Fatalf("ListTaskAttempts() start failure error: %v", err)
	}
	if len(startAttempts) != 1 || startAttempts[0].Status != types.TaskAttemptStartFailed || startAttempts[0].FailureKind != types.TaskFailureStart {
		t.Fatalf("start failure attempt = %+v", startAttempts)
	}
	shutdownEngineForTest(t, startEngine)

	timeoutCfg := testCfg
	timeoutCfg.TaskTimeout = 50 * time.Millisecond
	timeoutCfg.WorkflowTimeout = time.Second
	timeoutStore := inmemory.New()
	timeoutEngine := NewWithStore(timeoutCfg, discardedLogger(), timeoutStore)
	defer shutdownEngineForTest(t, timeoutEngine)
	timeoutID, err := timeoutEngine.SubmitWorkflow(context.Background(), workflowWithScript("sleep 1"))
	if err != nil {
		t.Fatalf("SubmitWorkflow() timeout error: %v", err)
	}
	waitForWorkflowStatus(t, timeoutEngine, timeoutID, types.WorkflowFailed)
	timeoutAttempts, err := timeoutStore.ListTaskAttempts(context.Background(), timeoutID, "task")
	if err != nil {
		t.Fatalf("ListTaskAttempts() timeout error: %v", err)
	}
	if len(timeoutAttempts) != 1 || timeoutAttempts[0].Status != types.TaskAttemptTimedOut || timeoutAttempts[0].FailureKind != types.TaskFailureTimeout || timeoutAttempts[0].ExitSignal == "" {
		t.Fatalf("timeout attempt = %+v", timeoutAttempts)
	}
}

func TestEngine_RecoveryRetriesExplicitlyAllowedAbandonedAttempt(t *testing.T) {
	store := inmemory.New()
	marker := filepath.Join(t.TempDir(), "abandoned-retry-side-effect")
	eng1 := NewWithStore(testCfg, discardedLogger(), store)
	id := "wf-abandoned-retry-recovery"
	seedRecoverableWorkflow(t, eng1, id, abandonedRetryWorkflow("printf 'run\\n' >> "+shellQuote(marker), 2, "100ms"), true)
	if err := eng1.prepareTaskAttempt(context.Background(), id, "task"); err != nil {
		t.Fatalf("prepareTaskAttempt() error: %v", err)
	}

	eng2 := NewWithStore(testCfg, discardedLogger(), store)
	defer shutdownEngineForTest(t, eng2)
	snapshot, err := eng2.GetWorkflowSnapshot(context.Background(), id)
	if err != nil {
		t.Fatalf("GetWorkflowSnapshot() error: %v", err)
	}
	if len(snapshot.Tasks) != 1 || snapshot.Tasks[0].Status != types.TaskWaitingRetry ||
		snapshot.Tasks[0].NextRunAt == nil || snapshot.Tasks[0].NextAttemptNumber != 2 ||
		snapshot.Tasks[0].RetryFailureKind != types.TaskFailureAbandoned || snapshot.Tasks[0].RetryDelay != 100*time.Millisecond {
		t.Fatalf("recovered retry task = %+v", snapshot.Tasks)
	}
	attempts, err := store.ListTaskAttempts(context.Background(), id, "task")
	if err != nil {
		t.Fatalf("ListTaskAttempts() error: %v", err)
	}
	if len(attempts) != 1 || attempts[0].Status != types.TaskAttemptAbandoned || attempts[0].FailureKind != types.TaskFailureAbandoned || attempts[0].RecoveredAt == nil {
		t.Fatalf("abandoned attempt recovery = %+v", attempts)
	}

	final := waitForWorkflowStatus(t, eng2, id, types.WorkflowSucceeded)
	if final.Tasks[0].Status != types.TaskSucceeded {
		t.Fatalf("recovered retry final task = %+v", final.Tasks[0])
	}
	attempts, err = store.ListTaskAttempts(context.Background(), id, "task")
	if err != nil {
		t.Fatalf("ListTaskAttempts() after retry error: %v", err)
	}
	if len(attempts) != 2 || attempts[0].Status != types.TaskAttemptAbandoned || attempts[1].Status != types.TaskAttemptSucceeded || attempts[1].AttemptNumber != 2 {
		t.Fatalf("abandoned retry attempts = %+v", attempts)
	}
	if got := countFileLines(t, marker); got != 1 {
		t.Fatalf("recovered retry executions = %d, want 1", got)
	}
}

func TestEngine_RecoveryFailsUnconfiguredAbandonedAttempt(t *testing.T) {
	store := inmemory.New()
	marker := filepath.Join(t.TempDir(), "prepared-recovery-side-effect")
	eng1 := NewWithStore(testCfg, discardedLogger(), store)
	id := "wf-prepared-recovery"
	seedRecoverableWorkflow(t, eng1, id, countingMarkerWorkflow(marker), false)
	if err := eng1.prepareTaskAttempt(context.Background(), id, "task"); err != nil {
		t.Fatalf("prepareTaskAttempt() error: %v", err)
	}

	eng2 := NewWithStore(testCfg, discardedLogger(), store)
	defer shutdownEngineForTest(t, eng2)
	waitForWorkflowStatus(t, eng2, id, types.WorkflowFailed)
	assertFileAbsent(t, marker)

	attempts, err := store.ListTaskAttempts(context.Background(), id, "task")
	if err != nil {
		t.Fatalf("ListTaskAttempts() error: %v", err)
	}
	if len(attempts) != 1 || attempts[0].Status != types.TaskAttemptAbandoned || attempts[0].FailureKind != types.TaskFailureAbandoned || attempts[0].RecoveredAt == nil {
		t.Fatalf("prepared attempt recovery = %+v", attempts)
	}
	snapshot, err := eng2.GetWorkflowSnapshot(context.Background(), id)
	if err != nil || snapshot.Tasks[0].Status != types.TaskFailed || snapshot.Tasks[0].NextRunAt != nil {
		t.Fatalf("unconfigured abandoned task = %+v, %v", snapshot.Tasks, err)
	}
	recoveredAt := *attempts[0].RecoveredAt
	if err := eng2.Recover(context.Background()); err != nil {
		t.Fatalf("second Recover() error: %v", err)
	}
	again, _ := store.ListTaskAttempts(context.Background(), id, "task")
	if len(again) != 1 || again[0].RecoveredAt == nil || !again[0].RecoveredAt.Equal(recoveredAt) {
		t.Fatalf("recovery was not idempotent: %+v", again)
	}
}

func TestEngine_RecoveryFailsWhenAbandonedAttemptExhaustsBudget(t *testing.T) {
	store := inmemory.New()
	marker := filepath.Join(t.TempDir(), "abandoned-exhausted-side-effect")
	eng1 := NewWithStore(testCfg, discardedLogger(), store)
	id := "wf-abandoned-exhausted-recovery"
	seedRecoverableWorkflow(t, eng1, id, abandonedRetryWorkflow("touch "+shellQuote(marker), 1, "1ms"), true)
	if err := eng1.prepareTaskAttempt(context.Background(), id, "task"); err != nil {
		t.Fatalf("prepareTaskAttempt() error: %v", err)
	}

	eng2 := NewWithStore(testCfg, discardedLogger(), store)
	defer shutdownEngineForTest(t, eng2)
	snapshot := waitForWorkflowStatus(t, eng2, id, types.WorkflowFailed)
	if snapshot.Tasks[0].Status != types.TaskFailed || snapshot.Tasks[0].NextRunAt != nil {
		t.Fatalf("exhausted abandoned task = %+v", snapshot.Tasks[0])
	}
	attempts, err := store.ListTaskAttempts(context.Background(), id, "task")
	if err != nil {
		t.Fatalf("ListTaskAttempts() error: %v", err)
	}
	if len(attempts) != 1 || attempts[0].Status != types.TaskAttemptAbandoned {
		t.Fatalf("exhausted abandoned attempts = %+v", attempts)
	}
	assertFileAbsent(t, marker)
}

func TestEngine_RecoveryMarksRunningAttemptLostWithoutRerun(t *testing.T) {
	store := inmemory.New()
	marker := filepath.Join(t.TempDir(), "lost-recovery-side-effect")
	eng1 := NewWithStore(testCfg, discardedLogger(), store)
	id := "wf-lost-recovery"
	seedRecoverableWorkflow(t, eng1, id, retryWorkflow("touch "+shellQuote(marker), 2, "[EXECUTION_FAILURE]", "[]", "100ms"), true)
	if err := eng1.prepareTaskAttempt(context.Background(), id, "task"); err != nil {
		t.Fatalf("prepareTaskAttempt() error: %v", err)
	}
	if err := eng1.startTaskAttempt(context.Background(), id, "task"); err != nil {
		t.Fatalf("startTaskAttempt() error: %v", err)
	}
	if err := exec.Command("bash", "-c", "printf 'once\\n' >> "+shellQuote(marker)).Run(); err != nil {
		t.Fatalf("simulate task side effect: %v", err)
	}

	eng2 := NewWithStore(testCfg, discardedLogger(), store)
	defer shutdownEngineForTest(t, eng2)
	waitForWorkflowStatus(t, eng2, id, types.WorkflowFailed)
	if got := countFileLines(t, marker); got != 1 {
		t.Fatalf("side effects after recovery = %d, want 1", got)
	}
	attempts, err := store.ListTaskAttempts(context.Background(), id, "task")
	if err != nil {
		t.Fatalf("ListTaskAttempts() error: %v", err)
	}
	if len(attempts) != 1 || attempts[0].Status != types.TaskAttemptLost || attempts[0].FailureKind != types.TaskFailureLost {
		t.Fatalf("running attempt recovery = %+v", attempts)
	}
	if err := eng2.Recover(context.Background()); err != nil {
		t.Fatalf("second Recover() error: %v", err)
	}
	if got := countFileLines(t, marker); got != 1 {
		t.Fatalf("recovery reran lost task, side effects = %d", got)
	}
}

func TestEngine_RecoveryLostAttemptSettlesAbandonedRetryWait(t *testing.T) {
	store := inmemory.New()
	abandonedMarker := filepath.Join(t.TempDir(), "mixed-abandoned-side-effect")
	lostMarker := filepath.Join(t.TempDir(), "mixed-lost-side-effect")
	workflow := []byte(fmt.Sprintf(`name: mixed-recovery
tasks:
  - id: abandoned
    script: %q
    retry:
      max_attempts: 2
      initial_backoff: "100ms"
      max_backoff: "100ms"
      multiplier: 1
      retry_on: [ABANDONED]
  - id: lost
    script: %q
    retry:
      max_attempts: 2
      initial_backoff: "100ms"
      max_backoff: "100ms"
      multiplier: 1
      retry_on: [EXECUTION_FAILURE]
`, "touch "+shellQuote(abandonedMarker), "touch "+shellQuote(lostMarker)))
	eng1 := NewWithStore(testCfg, discardedLogger(), store)
	id := "wf-mixed-recovery"
	seedRecoverableWorkflow(t, eng1, id, workflow, true)
	if err := eng1.prepareTaskAttempt(context.Background(), id, "abandoned"); err != nil {
		t.Fatalf("prepareTaskAttempt(abandoned) error: %v", err)
	}
	if err := eng1.prepareTaskAttempt(context.Background(), id, "lost"); err != nil {
		t.Fatalf("prepareTaskAttempt(lost) error: %v", err)
	}
	if err := eng1.startTaskAttempt(context.Background(), id, "lost"); err != nil {
		t.Fatalf("startTaskAttempt(lost) error: %v", err)
	}

	eng2 := NewWithStore(testCfg, discardedLogger(), store)
	defer shutdownEngineForTest(t, eng2)
	snapshot := waitForWorkflowStatus(t, eng2, id, types.WorkflowFailed)
	for _, task := range snapshot.Tasks {
		if task.Status != types.TaskFailed || task.NextRunAt != nil || task.NextAttemptNumber != 0 {
			t.Fatalf("mixed recovery task retained retry plan = %+v", task)
		}
	}
	abandonedAttempts, err := store.ListTaskAttempts(context.Background(), id, "abandoned")
	if err != nil {
		t.Fatalf("ListTaskAttempts(abandoned) error: %v", err)
	}
	lostAttempts, err := store.ListTaskAttempts(context.Background(), id, "lost")
	if err != nil {
		t.Fatalf("ListTaskAttempts(lost) error: %v", err)
	}
	if len(abandonedAttempts) != 1 || abandonedAttempts[0].Status != types.TaskAttemptAbandoned || len(lostAttempts) != 1 || lostAttempts[0].Status != types.TaskAttemptLost {
		t.Fatalf("mixed recovery attempts: abandoned=%+v lost=%+v", abandonedAttempts, lostAttempts)
	}
	time.Sleep(150 * time.Millisecond)
	abandonedAttempts, _ = store.ListTaskAttempts(context.Background(), id, "abandoned")
	lostAttempts, _ = store.ListTaskAttempts(context.Background(), id, "lost")
	if len(abandonedAttempts) != 1 || len(lostAttempts) != 1 {
		t.Fatalf("mixed recovery created a new attempt: abandoned=%+v lost=%+v", abandonedAttempts, lostAttempts)
	}
	assertFileAbsent(t, abandonedMarker)
	assertFileAbsent(t, lostMarker)
}

func TestEngine_RecoveryStartsWorkflowWithNoAttempts(t *testing.T) {
	store := inmemory.New()
	marker := filepath.Join(t.TempDir(), "safe-recovery-side-effect")
	eng1 := NewWithStore(testCfg, discardedLogger(), store)
	id := "wf-safe-recovery"
	seedRecoverableWorkflow(t, eng1, id, countingMarkerWorkflow(marker), false)

	eng2 := NewWithStore(testCfg, discardedLogger(), store)
	defer shutdownEngineForTest(t, eng2)
	waitForWorkflowStatus(t, eng2, id, types.WorkflowSucceeded)
	if got := countFileLines(t, marker); got != 1 {
		t.Fatalf("safe recovery executions = %d, want 1", got)
	}
	attempts, err := store.ListTaskAttempts(context.Background(), id, "task")
	if err != nil {
		t.Fatalf("ListTaskAttempts() error: %v", err)
	}
	if len(attempts) != 1 || attempts[0].Status != types.TaskAttemptSucceeded {
		t.Fatalf("safe recovery attempt = %+v", attempts)
	}
}

func TestEngine_RecoveryRetainsTaskExecutionContext(t *testing.T) {
	store := inmemory.New()
	workingDir := t.TempDir()
	resultPath := filepath.Join(workingDir, "recovery-context.txt")
	workflow := []byte(fmt.Sprintf(`name: recovery-execution-context
tasks:
  - id: task
    executor: local
    working_dir: %q
    env:
      RECOVERY_MODE: persisted
    script: printf '%%s|%%s' "$PWD" "$RECOVERY_MODE" > recovery-context.txt
`, workingDir))

	eng1 := NewWithStore(testCfg, discardedLogger(), store)
	seedRecoverableWorkflow(t, eng1, "wf-execution-context-recovery", workflow, false)

	eng2 := NewWithStore(testCfg, discardedLogger(), store)
	defer shutdownEngineForTest(t, eng2)
	waitForWorkflowStatus(t, eng2, "wf-execution-context-recovery", types.WorkflowSucceeded)
	data, err := os.ReadFile(resultPath)
	if err != nil {
		t.Fatalf("ReadFile(%s) error: %v", resultPath, err)
	}
	if got := string(data); got != workingDir+"|persisted" {
		t.Fatalf("recovered task context output = %q, want %q", got, workingDir+"|persisted")
	}
}

func TestEngine_RecoveryContinuesOnlyDownstreamOfPersistedSuccess(t *testing.T) {
	store := inmemory.New()
	firstMarker := filepath.Join(t.TempDir(), "first-side-effect")
	secondMarker := filepath.Join(t.TempDir(), "second-side-effect")
	workflow := workflowWithDependentScripts(
		"printf 'first\\n' >> "+shellQuote(firstMarker),
		"printf 'second\\n' >> "+shellQuote(secondMarker),
	)
	eng1 := NewWithStore(testCfg, discardedLogger(), store)
	id := "wf-partial-recovery"
	seedRecoverableWorkflow(t, eng1, id, workflow, true)
	if err := eng1.prepareTaskAttempt(context.Background(), id, "task"); err != nil {
		t.Fatalf("prepareTaskAttempt() error: %v", err)
	}
	if err := eng1.startTaskAttempt(context.Background(), id, "task"); err != nil {
		t.Fatalf("startTaskAttempt() error: %v", err)
	}
	if err := exec.Command("bash", "-c", "printf 'first\\n' >> "+shellQuote(firstMarker)).Run(); err != nil {
		t.Fatalf("simulate first task side effect: %v", err)
	}
	if err := eng1.persistTaskResult(id, types.TaskResult{TaskID: "task", ExecutorID: "task", Success: true}); err != nil {
		t.Fatalf("persistTaskResult() error: %v", err)
	}
	eng1.attempts.forget(id, "task")

	eng2 := NewWithStore(testCfg, discardedLogger(), store)
	defer shutdownEngineForTest(t, eng2)
	waitForWorkflowStatus(t, eng2, id, types.WorkflowSucceeded)
	if got := countFileLines(t, firstMarker); got != 1 {
		t.Fatalf("persisted successful task reran %d times", got)
	}
	if got := countFileLines(t, secondMarker); got != 1 {
		t.Fatalf("downstream task executions = %d, want 1", got)
	}
	firstAttempts, _ := store.ListTaskAttempts(context.Background(), id, "task")
	secondAttempts, _ := store.ListTaskAttempts(context.Background(), id, "downstream")
	if len(firstAttempts) != 1 || len(secondAttempts) != 1 {
		t.Fatalf("attempt history after partial recovery: first=%+v second=%+v", firstAttempts, secondAttempts)
	}
}

func TestEngine_RecoveryDoesNotRerunSucceededOrCancelledAttempts(t *testing.T) {
	store := inmemory.New()
	completedMarker := filepath.Join(t.TempDir(), "completed-side-effect")
	eng1 := NewWithStore(testCfg, discardedLogger(), store)
	completedID, err := eng1.SubmitWorkflow(context.Background(), countingMarkerWorkflow(completedMarker))
	if err != nil {
		t.Fatalf("SubmitWorkflow() error: %v", err)
	}
	waitForWorkflowStatus(t, eng1, completedID, types.WorkflowSucceeded)
	if got := countFileLines(t, completedMarker); got != 1 {
		t.Fatalf("completed task executions = %d, want 1", got)
	}

	cancelledMarker := filepath.Join(t.TempDir(), "cancelled-side-effect")
	cancelledID, err := eng1.SubmitWorkflow(context.Background(), workflowWithScript("printf 'once\\n' >> "+shellQuote(cancelledMarker)+"; sleep 30"))
	if err != nil {
		t.Fatalf("SubmitWorkflow() error: %v", err)
	}
	waitForFile(t, cancelledMarker)
	shutdownEngineForTest(t, eng1)
	waitForWorkflowStatus(t, eng1, cancelledID, types.WorkflowCancelled)

	eng2 := NewWithStore(testCfg, discardedLogger(), store)
	defer shutdownEngineForTest(t, eng2)
	if got := countFileLines(t, completedMarker); got != 1 {
		t.Fatalf("recovery reran completed task: %d", got)
	}
	if got := countFileLines(t, cancelledMarker); got != 1 {
		t.Fatalf("recovery reran cancelled task: %d", got)
	}
	completedAttempts, _ := store.ListTaskAttempts(context.Background(), completedID, "task")
	cancelledAttempts, _ := store.ListTaskAttempts(context.Background(), cancelledID, "task")
	if len(completedAttempts) != 1 || completedAttempts[0].Status != types.TaskAttemptSucceeded {
		t.Fatalf("completed attempt changed: %+v", completedAttempts)
	}
	if len(cancelledAttempts) != 1 || cancelledAttempts[0].Status != types.TaskAttemptCancelled {
		t.Fatalf("cancelled attempt changed: %+v", cancelledAttempts)
	}
}

func TestEngine_ExplicitRetryCreatesIndependentAttempts(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "retry-count")
	eng := NewWithStore(testCfg, discardedLogger(), inmemory.New())
	defer shutdownEngineForTest(t, eng)

	id, err := eng.SubmitWorkflow(context.Background(), retryWorkflow(
		"printf 'run\\n' >> "+shellQuote(marker)+"; if [ \"$(wc -l < "+shellQuote(marker)+")\" -eq 1 ]; then exit 7; fi",
		2, "[EXIT_NON_ZERO]", "[7]", "10ms",
	))
	if err != nil {
		t.Fatalf("SubmitWorkflow() error: %v", err)
	}
	snapshot := waitForWorkflowStatus(t, eng, id, types.WorkflowSucceeded)
	if snapshot.Tasks[0].Status != types.TaskSucceeded {
		t.Fatalf("task status = %s, want SUCCEEDED", snapshot.Tasks[0].Status)
	}
	if got := countFileLines(t, marker); got != 2 {
		t.Fatalf("real script executions = %d, want 2", got)
	}
	attempts, err := eng.ListTaskAttempts(context.Background(), id, "task")
	if err != nil {
		t.Fatalf("ListTaskAttempts() error: %v", err)
	}
	if len(attempts) != 2 || attempts[0].AttemptNumber != 1 || attempts[1].AttemptNumber != 2 ||
		attempts[0].Status != types.TaskAttemptFailed || attempts[1].Status != types.TaskAttemptSucceeded ||
		attempts[0].AttemptID == attempts[1].AttemptID {
		t.Fatalf("attempt history = %+v", attempts)
	}
	for _, attempt := range attempts {
		logs, err := eng.ListTaskAttemptLogs(context.Background(), attempt.AttemptID, 20)
		if err != nil || len(logs) == 0 {
			t.Fatalf("attempt %s logs = %+v, %v; want attempt-scoped logs", attempt.AttemptID, logs, err)
		}
		for _, log := range logs {
			if log.AttemptID != attempt.AttemptID {
				t.Fatalf("log %+v is associated with the wrong attempt", log)
			}
		}
	}
}

func TestEngine_DefaultFailureDoesNotRetry(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "default-no-retry")
	eng := NewWithStore(testCfg, discardedLogger(), inmemory.New())
	defer shutdownEngineForTest(t, eng)
	id, err := eng.SubmitWorkflow(context.Background(), workflowWithScript("printf 'run\\n' >> "+shellQuote(marker)+"; exit 7"))
	if err != nil {
		t.Fatalf("SubmitWorkflow() error: %v", err)
	}
	waitForWorkflowStatus(t, eng, id, types.WorkflowFailed)
	if got := countFileLines(t, marker); got != 1 {
		t.Fatalf("real script executions = %d, want 1", got)
	}
	attempts, _ := eng.ListTaskAttempts(context.Background(), id, "task")
	if len(attempts) != 1 || attempts[0].Status != types.TaskAttemptFailed {
		t.Fatalf("attempt history = %+v", attempts)
	}
}

func TestEngine_ExplicitStartFailureRetriesWithoutFirstScriptSideEffect(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "start-retry")
	eng := NewWithStore(testCfg, discardedLogger(), inmemory.New())
	defer shutdownEngineForTest(t, eng)
	calls := 0
	eng.scheduler = orchestrator.NewScheduler(1, testCfg.WorkflowTimeout, testCfg.TaskTimeout,
		func(ctx context.Context, task orchestrator.TaskDef, execution orchestrator.ExecutionContext, events chan<- types.ExecutionEvent) types.TaskResult {
			calls++
			if calls == 1 {
				return types.TaskResult{TaskID: task.ID, ExecutorID: task.ID, Error: "injected exec.Start failure", FailureKind: types.TaskFailureStart}
			}
			return executor.New(task.ID, discardedLogger()).Execute(ctx, task, execution, events)
		}, discardedLogger())
	id, err := eng.SubmitWorkflow(context.Background(), retryWorkflow(
		"printf 'run\\n' >> "+shellQuote(marker),
		2, "[START_FAILURE]", "[]", "10ms",
	))
	if err != nil {
		t.Fatalf("SubmitWorkflow() error: %v", err)
	}
	waitForWorkflowStatus(t, eng, id, types.WorkflowSucceeded)
	if got := countFileLines(t, marker); got != 1 {
		t.Fatalf("first failed start ran a script or retry ran too often: executions=%d", got)
	}
	attempts, _ := eng.ListTaskAttempts(context.Background(), id, "task")
	if len(attempts) != 2 || attempts[0].Status != types.TaskAttemptStartFailed || attempts[1].Status != types.TaskAttemptSucceeded {
		t.Fatalf("start retry attempts = %+v", attempts)
	}
}

func TestEngine_ExplicitTimeoutRetryCreatesSecondAttempt(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "timeout-retry")
	cfg := testCfg
	cfg.TaskTimeout = 30 * time.Millisecond
	cfg.WorkflowTimeout = time.Second
	eng := NewWithStore(cfg, discardedLogger(), inmemory.New())
	defer shutdownEngineForTest(t, eng)
	id, err := eng.SubmitWorkflow(context.Background(), retryWorkflow(
		"printf 'run\\n' >> "+shellQuote(marker)+"; if [ \"$(wc -l < "+shellQuote(marker)+")\" -eq 1 ]; then sleep 1; fi",
		2, "[TIMEOUT]", "[]", "10ms",
	))
	if err != nil {
		t.Fatalf("SubmitWorkflow() error: %v", err)
	}
	waitForWorkflowStatus(t, eng, id, types.WorkflowSucceeded)
	if got := countFileLines(t, marker); got != 2 {
		t.Fatalf("timeout retry executions = %d, want 2", got)
	}
	attempts, _ := eng.ListTaskAttempts(context.Background(), id, "task")
	if len(attempts) != 2 || attempts[0].Status != types.TaskAttemptTimedOut || attempts[1].Status != types.TaskAttemptSucceeded {
		t.Fatalf("timeout retry attempts = %+v", attempts)
	}
}

func TestEngine_CancelRetryWaitPreventsSecondExecution(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "cancel-retry")
	eng := NewWithStore(testCfg, discardedLogger(), inmemory.New())
	defer shutdownEngineForTest(t, eng)
	id, err := eng.SubmitWorkflow(context.Background(), retryWorkflow(
		"printf 'run\\n' >> "+shellQuote(marker)+"; exit 7",
		2, "[EXIT_NON_ZERO]", "[7]", "500ms",
	))
	if err != nil {
		t.Fatalf("SubmitWorkflow() error: %v", err)
	}
	waitForTaskStatus(t, eng, id, types.TaskWaitingRetry)
	if _, err := eng.CancelWorkflow(context.Background(), id); err != nil {
		t.Fatalf("CancelWorkflow() error: %v", err)
	}
	waitForWorkflowStatus(t, eng, id, types.WorkflowCancelled)
	waitForTaskStatus(t, eng, id, types.TaskCancelled)
	time.Sleep(600 * time.Millisecond)
	if got := countFileLines(t, marker); got != 1 {
		t.Fatalf("cancelled retry executed %d times, want 1", got)
	}
	attempts, err := eng.ListTaskAttempts(context.Background(), id, "task")
	if err != nil || len(attempts) != 1 {
		t.Fatalf("cancelled retry attempts = %+v, %v; want exactly one attempt", attempts, err)
	}
}

func TestEngine_ShutdownPreservesRetryWaitForRecovery(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "recover-retry")
	store := inmemory.New()
	eng1 := NewWithStore(testCfg, discardedLogger(), store)
	id, err := eng1.SubmitWorkflow(context.Background(), retryWorkflow(
		"printf 'run\\n' >> "+shellQuote(marker)+"; if [ \"$(wc -l < "+shellQuote(marker)+")\" -eq 1 ]; then exit 7; fi",
		2, "[EXIT_NON_ZERO]", "[7]", "150ms",
	))
	if err != nil {
		t.Fatalf("SubmitWorkflow() error: %v", err)
	}
	waitForTaskStatus(t, eng1, id, types.TaskWaitingRetry)
	shutdownEngineForTest(t, eng1)

	eng2 := NewWithStore(testCfg, discardedLogger(), store)
	defer shutdownEngineForTest(t, eng2)
	waitForWorkflowStatus(t, eng2, id, types.WorkflowSucceeded)
	if got := countFileLines(t, marker); got != 2 {
		t.Fatalf("recovered retry executions = %d, want 2", got)
	}
	attempts, _ := eng2.ListTaskAttempts(context.Background(), id, "task")
	if len(attempts) != 2 || attempts[1].AttemptNumber != 2 {
		t.Fatalf("attempt history after recovery = %+v", attempts)
	}
}

func TestEngine_DuplicateRetryWakeupsCreateOneNextAttempt(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "duplicate-wakeup")
	eng := NewWithStore(testCfg, discardedLogger(), inmemory.New())
	defer shutdownEngineForTest(t, eng)
	id, err := eng.SubmitWorkflow(context.Background(), retryWorkflow(
		"printf 'run\\n' >> "+shellQuote(marker)+"; if [ \"$(wc -l < "+shellQuote(marker)+")\" -eq 1 ]; then exit 7; fi",
		2, "[EXIT_NON_ZERO]", "[7]", "100ms",
	))
	if err != nil {
		t.Fatalf("SubmitWorkflow() error: %v", err)
	}
	waitForTaskStatus(t, eng, id, types.TaskWaitingRetry)
	// These are duplicate early wakeups. The durable due-time check must not
	// create an attempt before the timer, and the later timer must create only one.
	eng.launchRetryWorkflow(id, "task")
	eng.launchRetryWorkflow(id, "task")
	waitForWorkflowStatus(t, eng, id, types.WorkflowSucceeded)
	if got := countFileLines(t, marker); got != 2 {
		t.Fatalf("duplicate wakeups executed script %d times, want 2", got)
	}
	attempts, _ := eng.ListTaskAttempts(context.Background(), id, "task")
	if len(attempts) != 2 {
		t.Fatalf("attempt count = %d, want 2: %+v", len(attempts), attempts)
	}
}

func TestEngine_MultipleWaitingRetriesHonorIndependentDueTimes(t *testing.T) {
	for _, restart := range []bool{false, true} {
		name := "without-restart"
		if restart {
			name = "after-restart"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			markers := map[string]string{
				"task-a": filepath.Join(dir, "task-a-runs"),
				"task-b": filepath.Join(dir, "task-b-runs"),
			}
			base := time.Date(2026, 8, 31, 0, 0, 0, 0, time.UTC)
			currentTime := base
			var clockMu sync.RWMutex
			now := func() time.Time {
				clockMu.RLock()
				defer clockMu.RUnlock()
				return currentTime
			}
			setTime := func(value time.Time) {
				clockMu.Lock()
				currentTime = value
				clockMu.Unlock()
			}

			cfg := testCfg
			cfg.MaxConcurrentTasks = 2
			cfg.MaxConcurrentTasksPerWorkflow = 2
			cfg.WorkflowTimeout = 2 * time.Hour
			store := inmemory.New()
			newEngine := func() *Engine {
				return NewWithStore(cfg, discardedLogger(), store, WithClock(now), WithRetryRandom(func() float64 { return 0.5 }))
			}

			eng := newEngine()
			workflow := twoWaitingRetryWorkflow(markers["task-a"], markers["task-b"])
			id, err := eng.SubmitWorkflow(context.Background(), workflow)
			if err != nil {
				t.Fatalf("SubmitWorkflow() error: %v", err)
			}
			retrySnapshot := waitForTaskStatuses(t, eng, id, map[string]types.TaskStatus{
				"task-a": types.TaskWaitingRetry,
				"task-b": types.TaskWaitingRetry,
			})
			dueTimes := make(map[string]time.Time, len(retrySnapshot.Tasks))
			for _, task := range retrySnapshot.Tasks {
				if task.NextRunAt == nil {
					t.Fatalf("%s next_run_at is nil", task.TaskID)
				}
				dueTimes[task.TaskID] = *task.NextRunAt
			}
			if !dueTimes["task-a"].Equal(base.Add(10*time.Minute)) || !dueTimes["task-b"].Equal(base.Add(20*time.Minute)) || !dueTimes["task-a"].Before(dueTimes["task-b"]) {
				t.Fatalf("retry due times = %+v", dueTimes)
			}
			assertAttemptHistory(t, eng, id, "task-a", types.TaskAttemptFailed)
			assertAttemptHistory(t, eng, id, "task-b", types.TaskAttemptFailed)

			if restart {
				shutdownEngineForTest(t, eng)
				eng = newEngine()
			}
			defer shutdownEngineForTest(t, eng)

			setTime(base.Add(10 * time.Minute))
			eng.launchRetryWorkflow(id, "task-a")
			waitForTaskStatuses(t, eng, id, map[string]types.TaskStatus{
				"task-a": types.TaskSucceeded,
				"task-b": types.TaskWaitingRetry,
			})
			assertAttemptHistory(t, eng, id, "task-a", types.TaskAttemptFailed, types.TaskAttemptSucceeded)
			assertAttemptHistory(t, eng, id, "task-b", types.TaskAttemptFailed)
			if got := countFileLines(t, markers["task-a"]); got != 2 {
				t.Fatalf("task-a executions = %d, want 2", got)
			}
			if got := countFileLines(t, markers["task-b"]); got != 1 {
				t.Fatalf("task-b executions before next_run_at = %d, want 1", got)
			}

			setTime(base.Add(20 * time.Minute))
			eng.launchRetryWorkflow(id, "task-b")
			waitForWorkflowStatus(t, eng, id, types.WorkflowSucceeded)
			assertAttemptHistory(t, eng, id, "task-a", types.TaskAttemptFailed, types.TaskAttemptSucceeded)
			assertAttemptHistory(t, eng, id, "task-b", types.TaskAttemptFailed, types.TaskAttemptSucceeded)
			if got := countFileLines(t, markers["task-b"]); got != 2 {
				t.Fatalf("task-b executions after next_run_at = %d, want 2", got)
			}
		})
	}
}

func TestEngine_MaxAttemptsEndsInFinalFailure(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "max-attempts")
	eng := NewWithStore(testCfg, discardedLogger(), inmemory.New())
	defer shutdownEngineForTest(t, eng)
	id, err := eng.SubmitWorkflow(context.Background(), retryWorkflow(
		"printf 'run\\n' >> "+shellQuote(marker)+"; exit 7",
		2, "[EXIT_NON_ZERO]", "[7]", "10ms",
	))
	if err != nil {
		t.Fatalf("SubmitWorkflow() error: %v", err)
	}
	waitForWorkflowStatus(t, eng, id, types.WorkflowFailed)
	if got := countFileLines(t, marker); got != 2 {
		t.Fatalf("real script executions = %d, want max_attempts=2", got)
	}
	attempts, _ := eng.ListTaskAttempts(context.Background(), id, "task")
	if len(attempts) != 2 || attempts[1].Status != types.TaskAttemptFailed {
		t.Fatalf("final attempt history = %+v", attempts)
	}
}

func TestEngine_DeadlineTooCloseDoesNotScheduleRetry(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "deadline-retry")
	cfg := testCfg
	cfg.WorkflowTimeout = 100 * time.Millisecond
	cfg.TaskTimeout = time.Second
	eng := NewWithStore(cfg, discardedLogger(), inmemory.New())
	defer shutdownEngineForTest(t, eng)
	id, err := eng.SubmitWorkflow(context.Background(), retryWorkflow(
		"printf 'run\\n' >> "+shellQuote(marker)+"; sleep 0.08; exit 7",
		2, "[EXIT_NON_ZERO]", "[7]", "50ms",
	))
	if err != nil {
		t.Fatalf("SubmitWorkflow() error: %v", err)
	}
	waitForWorkflowStatus(t, eng, id, types.WorkflowFailed)
	if got := countFileLines(t, marker); got != 1 {
		t.Fatalf("deadline exhausted task executed %d times, want 1", got)
	}
	snapshot, err := eng.GetWorkflowSnapshot(context.Background(), id)
	if err != nil || snapshot.Tasks[0].Status != types.TaskFailed || snapshot.Tasks[0].NextRunAt != nil {
		t.Fatalf("deadline final task snapshot = %+v, %v", snapshot.Tasks, err)
	}
}

func TestEngine_WorkflowFailureClearsPendingRetryPlan(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "blocked-retry")
	eng := NewWithStore(testCfg, discardedLogger(), inmemory.New())
	defer shutdownEngineForTest(t, eng)
	workflow := []byte(fmt.Sprintf(`name: parallel-failure
tasks:
  - id: retrying
    script: %q
    retry:
      max_attempts: 2
      initial_backoff: "100ms"
      max_backoff: "100ms"
      multiplier: 1
      retry_on: [EXIT_NON_ZERO]
      retry_exit_codes: [7]
  - id: fatal
    script: "sleep 0.03; exit 8"
`, "printf 'run\\n' >> "+shellQuote(marker)+"; exit 7"))
	id, err := eng.SubmitWorkflow(context.Background(), workflow)
	if err != nil {
		t.Fatalf("SubmitWorkflow() error: %v", err)
	}
	waitForWorkflowStatus(t, eng, id, types.WorkflowFailed)
	time.Sleep(150 * time.Millisecond)
	snapshot, err := eng.GetWorkflowSnapshot(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	for _, task := range snapshot.Tasks {
		if task.TaskID == "retrying" && (task.Status != types.TaskFailed || task.NextRunAt != nil) {
			t.Fatalf("retry task after workflow failure = %+v", task)
		}
	}
	if got := countFileLines(t, marker); got != 1 {
		t.Fatalf("blocked retry executed %d times, want 1", got)
	}
}

func seedRecoverableWorkflow(t *testing.T, eng *Engine, workflowID string, workflow []byte, running bool) {
	t.Helper()
	dag, err := orchestrator.ParseWorkflow(workflow)
	if err != nil {
		t.Fatalf("ParseWorkflow() error: %v", err)
	}
	if err := eng.execution.resolve(dag, ""); err != nil {
		t.Fatalf("execution.resolve() error: %v", err)
	}
	if err := eng.persistInitialWorkflow(context.Background(), workflowID, workflow, dag, time.Now().UTC()); err != nil {
		t.Fatalf("persistInitialWorkflow() error: %v", err)
	}
	if running {
		if err := eng.transitionWorkflowStatusWithRetry(workflowID, types.WorkflowRunning, ""); err != nil {
			t.Fatalf("transitionWorkflowStatusWithRetry() error: %v", err)
		}
	}
}

func shutdownEngineForTest(t *testing.T, eng *Engine) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := eng.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown() error: %v", err)
	}
}

func countFileLines(t *testing.T, path string) int {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile(%s) error: %v", path, err)
	}
	return len(strings.Fields(strings.TrimSpace(string(data))))
}

type launchGateCancelStore struct {
	repository.Store
	entered chan struct{}
	once    sync.Once
}

func (s *launchGateCancelStore) TransitionTaskAttempt(ctx context.Context, transition repository.TaskAttemptTransition) (repository.TaskAttempt, error) {
	if transition.ToStatus == types.TaskAttemptRunning {
		s.once.Do(func() { close(s.entered) })
		<-ctx.Done()
		return repository.TaskAttempt{}, ctx.Err()
	}
	return s.Store.TransitionTaskAttempt(ctx, transition)
}

type cancelFaultStore struct {
	repository.Store

	mu                        sync.Mutex
	failTaskQueries           int
	failCancelTransitions     map[string]int
	conflictCancelTransitions map[string]int
}

func (s *cancelFaultStore) GetWorkflowTasks(ctx context.Context, workflowID string) ([]repository.WorkflowTask, error) {
	s.mu.Lock()
	if s.failTaskQueries > 0 {
		s.failTaskQueries--
		s.mu.Unlock()
		return nil, errors.New("injected cancel task query failure")
	}
	s.mu.Unlock()
	return s.Store.GetWorkflowTasks(ctx, workflowID)
}

func (s *cancelFaultStore) TransitionTaskStatus(ctx context.Context, transition repository.TaskStatusTransition) (repository.WorkflowTask, error) {
	if transition.ToStatus == types.TaskCancelled {
		s.mu.Lock()
		if remaining := s.failCancelTransitions[transition.TaskID]; remaining > 0 {
			s.failCancelTransitions[transition.TaskID] = remaining - 1
			s.mu.Unlock()
			return repository.WorkflowTask{}, errors.New("injected cancel task transition failure")
		}
		if remaining := s.conflictCancelTransitions[transition.TaskID]; remaining > 0 {
			s.conflictCancelTransitions[transition.TaskID] = remaining - 1
			s.mu.Unlock()
			return repository.WorkflowTask{}, repository.ErrVersionConflict
		}
		s.mu.Unlock()
	}
	return s.Store.TransitionTaskStatus(ctx, transition)
}

func seedCancellationWorkflow(t *testing.T, store repository.Store, workflowID string, taskStatuses map[string]types.TaskStatus) {
	t.Helper()
	now := time.Now().UTC()
	if err := store.SaveWorkflow(context.Background(), repository.Workflow{
		WorkflowID: workflowID, Status: types.WorkflowRunning, Version: 1,
		SubmittedAt: now, CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatalf("SaveWorkflow() error: %v", err)
	}
	for taskID, taskStatus := range taskStatuses {
		task := repository.WorkflowTask{
			WorkflowID: workflowID, TaskID: taskID, Status: taskStatus, Version: 1,
			CreatedAt: now, UpdatedAt: now,
		}
		if taskStatus == types.TaskWaitingRetry {
			nextRunAt := now.Add(time.Hour)
			task.NextRunAt = &nextRunAt
			task.NextAttemptNumber = 2
			task.RetryFailureKind = types.TaskFailureExitNonZero
			task.RetryDelay = time.Hour
		}
		if err := store.UpsertTask(context.Background(), task); err != nil {
			t.Fatalf("UpsertTask(%s) error: %v", taskID, err)
		}
	}
}

func assertCancellationSnapshot(t *testing.T, store repository.Store, workflowID string, workflowStatus types.WorkflowStatus, taskStatuses map[string]types.TaskStatus) {
	t.Helper()
	snapshot, err := store.GetWorkflowSnapshot(context.Background(), workflowID)
	if err != nil {
		t.Fatalf("GetWorkflowSnapshot(%s) error: %v", workflowID, err)
	}
	if snapshot.Workflow.Status != workflowStatus {
		t.Fatalf("workflow %s status = %s, want %s", workflowID, snapshot.Workflow.Status, workflowStatus)
	}
	if len(snapshot.Tasks) != len(taskStatuses) {
		t.Fatalf("workflow %s task count = %d, want %d", workflowID, len(snapshot.Tasks), len(taskStatuses))
	}
	for _, task := range snapshot.Tasks {
		want, ok := taskStatuses[task.TaskID]
		if !ok || task.Status != want {
			t.Fatalf("workflow %s task %s status = %s, want %s", workflowID, task.TaskID, task.Status, want)
		}
		if task.Status != types.TaskWaitingRetry && (task.NextRunAt != nil || task.NextAttemptNumber != 0 || task.RetryFailureKind != types.TaskFailureNone || task.RetryDelay != 0) {
			t.Fatalf("workflow %s task %s retained retry plan after status %s: %+v", workflowID, task.TaskID, task.Status, task)
		}
	}
}

type faultStore struct {
	repository.Store

	failInitialSave         bool
	failRunningTransition   bool
	failTaskStartTransition bool
	failCompletedTransition bool
	failCreateAttempt       bool
	failAttemptLaunch       bool
	failAttemptResult       bool
}

func (s *faultStore) RunInTx(ctx context.Context, fn func(context.Context, repository.TxStore) error) error {
	if !s.failInitialSave && !s.failTaskStartTransition && !s.failCreateAttempt && !s.failAttemptResult {
		return s.Store.RunInTx(ctx, fn)
	}
	return s.Store.RunInTx(ctx, func(txCtx context.Context, tx repository.TxStore) error {
		return fn(txCtx, faultTx{
			TxStore:                 tx,
			failSaveWorkflow:        s.failInitialSave,
			failTaskStartTransition: s.failTaskStartTransition,
			failCreateAttempt:       s.failCreateAttempt,
			failAttemptResult:       s.failAttemptResult,
		})
	})
}

func (s *faultStore) TransitionWorkflowStatus(ctx context.Context, transition repository.WorkflowStatusTransition) (repository.Workflow, error) {
	if s.failRunningTransition && transition.ToStatus == types.WorkflowRunning {
		return repository.Workflow{}, errors.New("injected workflow RUNNING persistence failure")
	}
	if s.failCompletedTransition && transition.ToStatus == types.WorkflowSucceeded {
		s.failCompletedTransition = false
		return repository.Workflow{}, errors.New("injected workflow SUCCEEDED persistence failure")
	}
	return s.Store.TransitionWorkflowStatus(ctx, transition)
}

func (s *faultStore) TransitionTaskAttempt(ctx context.Context, transition repository.TaskAttemptTransition) (repository.TaskAttempt, error) {
	if s.failAttemptLaunch && transition.ToStatus == types.TaskAttemptRunning {
		return repository.TaskAttempt{}, errors.New("injected task attempt launch persistence failure")
	}
	return s.Store.TransitionTaskAttempt(ctx, transition)
}

func (s *faultStore) TransitionTaskStatus(ctx context.Context, transition repository.TaskStatusTransition) (repository.WorkflowTask, error) {
	if s.failTaskStartTransition && transition.ToStatus == types.TaskRunning {
		return repository.WorkflowTask{}, errors.New("injected task RUNNING persistence failure")
	}
	return s.Store.TransitionTaskStatus(ctx, transition)
}

type faultTx struct {
	repository.TxStore
	failSaveWorkflow        bool
	failTaskStartTransition bool
	failCreateAttempt       bool
	failAttemptResult       bool
}

func (tx faultTx) SaveWorkflow(ctx context.Context, workflow repository.Workflow) error {
	if tx.failSaveWorkflow {
		return errors.New("injected initial workflow persistence failure")
	}
	return tx.TxStore.SaveWorkflow(ctx, workflow)
}

func (tx faultTx) TransitionTaskStatus(ctx context.Context, transition repository.TaskStatusTransition) (repository.WorkflowTask, error) {
	if tx.failTaskStartTransition && transition.ToStatus == types.TaskRunning {
		return repository.WorkflowTask{}, errors.New("injected task RUNNING persistence failure")
	}
	return tx.TxStore.TransitionTaskStatus(ctx, transition)
}

func (tx faultTx) CreateTaskAttempt(ctx context.Context, attempt repository.TaskAttempt) error {
	if tx.failCreateAttempt {
		return errors.New("injected task attempt creation failure")
	}
	return tx.TxStore.CreateTaskAttempt(ctx, attempt)
}

func (tx faultTx) TransitionTaskAttempt(ctx context.Context, transition repository.TaskAttemptTransition) (repository.TaskAttempt, error) {
	if tx.failAttemptResult && transition.ToStatus == types.TaskAttemptSucceeded {
		return repository.TaskAttempt{}, errors.New("injected task attempt result persistence failure")
	}
	return tx.TxStore.TransitionTaskAttempt(ctx, transition)
}

func discardedLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func markerWorkflow(marker string) []byte {
	return workflowWithScript("touch " + shellQuote(marker))
}

func countingMarkerWorkflow(marker string) []byte {
	return workflowWithScript("printf 'once\\n' >> " + shellQuote(marker))
}

func workflowWithScript(script string) []byte {
	return []byte(fmt.Sprintf("name: lifecycle-test\ntasks:\n  - id: task\n    script: %q\n", script))
}

func workflowWithDependentScripts(first, second string) []byte {
	return []byte(fmt.Sprintf(
		"name: lifecycle-dependency-test\ntasks:\n  - id: task\n    script: %q\n  - id: downstream\n    script: %q\n    depends_on: [task]\n",
		first,
		second,
	))
}

func retryWorkflow(script string, maxAttempts int, retryOn, exitCodes, backoff string) []byte {
	return []byte(fmt.Sprintf(`name: retry-test
tasks:
  - id: task
    script: %q
    retry:
      max_attempts: %d
      initial_backoff: %q
      max_backoff: %q
      multiplier: 1
      jitter: 0
      retry_on: %s
      retry_exit_codes: %s
`, script, maxAttempts, backoff, backoff, retryOn, exitCodes))
}

func twoWaitingRetryWorkflow(taskAMarker, taskBMarker string) []byte {
	command := func(marker string) string {
		quoted := shellQuote(marker)
		return "printf 'run\\n' >> " + quoted + "; if [ \"$(wc -l < " + quoted + ")\" -eq 1 ]; then exit 7; fi"
	}
	return []byte(fmt.Sprintf(`name: multiple-waiting-retries
tasks:
  - id: task-a
    script: %q
    retry:
      max_attempts: 2
      initial_backoff: "10m"
      max_backoff: "10m"
      multiplier: 1
      jitter: 0
      retry_on: [EXIT_NON_ZERO]
      retry_exit_codes: [7]
  - id: task-b
    script: %q
    retry:
      max_attempts: 2
      initial_backoff: "20m"
      max_backoff: "20m"
      multiplier: 1
      jitter: 0
      retry_on: [EXIT_NON_ZERO]
      retry_exit_codes: [7]
`, command(taskAMarker), command(taskBMarker)))
}

func abandonedRetryWorkflow(script string, maxAttempts int, backoff string) []byte {
	return retryWorkflow(script, maxAttempts, "[ABANDONED]", "[]", backoff)
}

func shellQuote(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "'\\\\''") + "'"
}

func assertFileAbsent(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("script side effect exists at %s, stat error = %v", path, err)
	}
}

func waitForWorkflowStatus(t *testing.T, eng *Engine, workflowID string, want types.WorkflowStatus) repository.WorkflowSnapshot {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		snapshot, err := eng.GetWorkflowSnapshot(context.Background(), workflowID)
		if err == nil && snapshot.Workflow.Status == want {
			return snapshot
		}
		time.Sleep(10 * time.Millisecond)
	}

	snapshot, err := eng.GetWorkflowSnapshot(context.Background(), workflowID)
	if err != nil {
		t.Fatalf("GetWorkflowSnapshot(%s) error: %v", workflowID, err)
	}
	t.Fatalf("workflow %s status = %s, want %s (error=%q)", workflowID, snapshot.Workflow.Status, want, snapshot.Workflow.Error)
	return repository.WorkflowSnapshot{}
}

func waitForTaskStatus(t *testing.T, eng *Engine, workflowID string, want types.TaskStatus) repository.WorkflowSnapshot {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		snapshot, err := eng.GetWorkflowSnapshot(context.Background(), workflowID)
		if err == nil && len(snapshot.Tasks) == 1 && snapshot.Tasks[0].Status == want {
			return snapshot
		}
		time.Sleep(10 * time.Millisecond)
	}
	snapshot, err := eng.GetWorkflowSnapshot(context.Background(), workflowID)
	if err != nil {
		t.Fatalf("GetWorkflowSnapshot(%s) error: %v", workflowID, err)
	}
	t.Fatalf("workflow %s task status = %s, want %s", workflowID, snapshot.Tasks[0].Status, want)
	return repository.WorkflowSnapshot{}
}

func waitForTaskStatuses(t *testing.T, eng *Engine, workflowID string, want map[string]types.TaskStatus) repository.WorkflowSnapshot {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		snapshot, err := eng.GetWorkflowSnapshot(context.Background(), workflowID)
		if err == nil {
			remaining := len(want)
			for _, task := range snapshot.Tasks {
				if status, ok := want[task.TaskID]; ok && task.Status == status {
					remaining--
				}
			}
			if remaining == 0 {
				return snapshot
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	snapshot, err := eng.GetWorkflowSnapshot(context.Background(), workflowID)
	if err != nil {
		t.Fatalf("GetWorkflowSnapshot(%s) error: %v", workflowID, err)
	}
	t.Fatalf("workflow %s tasks = %+v, want statuses %+v (workflow=%s error=%q)", workflowID, snapshot.Tasks, want, snapshot.Workflow.Status, snapshot.Workflow.Error)
	return repository.WorkflowSnapshot{}
}

func assertAttemptHistory(t *testing.T, eng *Engine, workflowID, taskID string, want ...types.TaskAttemptStatus) {
	t.Helper()
	attempts, err := eng.ListTaskAttempts(context.Background(), workflowID, taskID)
	if err != nil {
		t.Fatalf("ListTaskAttempts(%s) error: %v", taskID, err)
	}
	if len(attempts) != len(want) {
		t.Fatalf("%s attempts = %+v, want %d", taskID, attempts, len(want))
	}
	for index, status := range want {
		if attempts[index].AttemptNumber != uint32(index+1) || attempts[index].Status != status {
			t.Fatalf("%s attempt history = %+v, want attempt #%d %s", taskID, attempts, index+1, status)
		}
	}
}

func waitForFile(t *testing.T, path string) string {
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
	t.Fatalf("timed out waiting for %s", path)
	return ""
}

func waitForProcessExit(t *testing.T, pid int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		err := syscall.Kill(pid, 0)
		if errors.Is(err, syscall.ESRCH) {
			return
		}
		if err != nil {
			t.Fatalf("check process %d: %v", pid, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("process %d is still present after shutdown", pid)
}
