package orchestrator

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nexus-ops/nexus-ops/pkg/types"
)

func TestSchedulerRun_DispatchReadyBoundsTaskGoroutines(t *testing.T) {
	const (
		taskCount     = 40
		maxConcurrent = 3
	)
	tasks := make([]TaskDef, 0, taskCount)
	for i := 0; i < taskCount; i++ {
		tasks = append(tasks, TaskDef{ID: string(rune('a' + i)), Script: "true"})
	}
	dag, err := BuildDAG(WorkflowDef{Tasks: tasks})
	if err != nil {
		t.Fatalf("BuildDAG() error: %v", err)
	}

	release := make(chan struct{})
	var started atomic.Int32
	execFn := func(_ context.Context, task TaskDef, _ ExecutionContext, _ chan<- types.ExecutionEvent) types.TaskResult {
		started.Add(1)
		<-release
		return types.TaskResult{ExecutorID: task.ID, TaskID: task.ID, Success: true}
	}
	scheduler := NewScheduler(maxConcurrent, time.Second, time.Second, execFn, testSchedulerLogger())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	run := newSchedulerRun(scheduler, ctx, cancel, dag, make(chan types.ExecutionEvent, taskCount))

	run.enqueue(dag.Ready())
	run.dispatchReady()
	waitForAtomicValue(t, &started, maxConcurrent)

	if run.inFlight != maxConcurrent {
		t.Fatalf("inFlight = %d, want %d", run.inFlight, maxConcurrent)
	}
	if got := len(run.ready); got != taskCount-maxConcurrent {
		t.Fatalf("queued ready tasks = %d, want %d", got, taskCount-maxConcurrent)
	}

	close(release)
	run.wg.Wait()
}

func TestScheduler_CallbackProtocolOrderAndTaskMutation(t *testing.T) {
	dag, err := BuildDAG(WorkflowDef{Tasks: []TaskDef{{ID: "task", Script: "true"}}})
	if err != nil {
		t.Fatalf("BuildDAG() error: %v", err)
	}

	var order []string
	var executedContext ExecutionContext
	scheduler := NewScheduler(1, time.Second, time.Second,
		func(_ context.Context, task TaskDef, execution ExecutionContext, _ chan<- types.ExecutionEvent) types.TaskResult {
			order = append(order, "execute")
			executedContext = execution
			return types.TaskResult{ExecutorID: task.ID, TaskID: task.ID, Success: true}
		}, testSchedulerLogger()).
		WithBeforeExecute(func(context.Context, TaskDef) error {
			order = append(order, "before-execute")
			return nil
		}).
		WithBeforeLaunch(func(_ context.Context, _ TaskDef) (ExecutionContext, error) {
			order = append(order, "before-launch")
			return ExecutionContext{WorkflowID: "wf-test", AttemptID: "attempt-test"}, nil
		}).
		WithAfterExecute(func(context.Context, TaskDef, types.TaskResult) (TaskResultAction, error) {
			order = append(order, "after-execute")
			return TaskResultSuccess, nil
		})

	if _, err := scheduler.Run(context.Background(), dag, make(chan types.ExecutionEvent, 1)); err != nil {
		t.Fatalf("Run() error: %v", err)
	}
	wantOrder := []string{"before-execute", "before-launch", "execute", "after-execute"}
	if len(order) != len(wantOrder) {
		t.Fatalf("callback order = %v, want %v", order, wantOrder)
	}
	for i := range wantOrder {
		if order[i] != wantOrder[i] {
			t.Fatalf("callback order = %v, want %v", order, wantOrder)
		}
	}
	if executedContext.WorkflowID != "wf-test" || executedContext.AttemptID != "attempt-test" {
		t.Fatalf("executor context = workflow %q attempt %q", executedContext.WorkflowID, executedContext.AttemptID)
	}
}

func TestScheduler_BeforeExecuteFailurePreventsExecutorLaunch(t *testing.T) {
	dag, err := BuildDAG(WorkflowDef{Tasks: []TaskDef{{ID: "task", Script: "true"}}})
	if err != nil {
		t.Fatalf("BuildDAG() error: %v", err)
	}

	var executorCalled atomic.Bool
	var observedFailure types.TaskFailureKind
	scheduler := NewScheduler(1, time.Second, time.Second,
		func(_ context.Context, task TaskDef, _ ExecutionContext, _ chan<- types.ExecutionEvent) types.TaskResult {
			executorCalled.Store(true)
			return types.TaskResult{ExecutorID: task.ID, TaskID: task.ID, Success: true}
		}, testSchedulerLogger()).
		WithBeforeExecute(func(context.Context, TaskDef) error {
			return errors.New("persist start gate")
		}).
		WithAfterExecute(func(_ context.Context, _ TaskDef, result types.TaskResult) (TaskResultAction, error) {
			observedFailure = result.FailureKind
			return TaskResultFailure, nil
		})

	if _, err := scheduler.Run(context.Background(), dag, make(chan types.ExecutionEvent, 1)); err == nil {
		t.Fatal("Run() succeeded after BeforeExecute failure")
	}
	if executorCalled.Load() {
		t.Fatal("executor was called after BeforeExecute failure")
	}
	if observedFailure != types.TaskFailureStatePersistence {
		t.Fatalf("failure kind = %q, want %q", observedFailure, types.TaskFailureStatePersistence)
	}
}

func TestScheduler_BeforeLaunchClassifiesContextAndPersistenceErrors(t *testing.T) {
	for _, tt := range []struct {
		name string
		err  error
		want types.TaskFailureKind
	}{
		{name: "cancelled", err: context.Canceled, want: types.TaskFailureCancelled},
		{name: "repository failure", err: errors.New("repository unavailable"), want: types.TaskFailureStatePersistence},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dag, err := BuildDAG(WorkflowDef{Tasks: []TaskDef{{ID: "task", Script: "true"}}})
			if err != nil {
				t.Fatalf("BuildDAG() error: %v", err)
			}

			var executorCalled atomic.Bool
			var observed types.TaskResult
			scheduler := NewScheduler(1, time.Second, time.Second,
				func(_ context.Context, task TaskDef, _ ExecutionContext, _ chan<- types.ExecutionEvent) types.TaskResult {
					executorCalled.Store(true)
					return types.TaskResult{ExecutorID: task.ID, TaskID: task.ID, Success: true}
				}, testSchedulerLogger()).
				WithBeforeLaunch(func(context.Context, TaskDef) (ExecutionContext, error) {
					return ExecutionContext{}, tt.err
				}).
				WithAfterExecute(func(_ context.Context, _ TaskDef, result types.TaskResult) (TaskResultAction, error) {
					observed = result
					return TaskResultFailure, nil
				})

			if _, err := scheduler.Run(context.Background(), dag, make(chan types.ExecutionEvent, 1)); err == nil {
				t.Fatal("Run() succeeded after BeforeLaunch failure")
			}
			if executorCalled.Load() {
				t.Fatal("executor was called after BeforeLaunch failure")
			}
			if observed.FailureKind != tt.want {
				t.Fatalf("failure kind = %q, want %q", observed.FailureKind, tt.want)
			}
			if !strings.Contains(observed.Error, tt.err.Error()) {
				t.Fatalf("result error = %q, want %q", observed.Error, tt.err)
			}
		})
	}
}

func TestScheduler_RetryWaitPausesDAGWithoutUnlockingDownstream(t *testing.T) {
	dag, err := BuildDAG(WorkflowDef{Tasks: []TaskDef{
		{ID: "a", Script: "true"},
		{ID: "b", Script: "true", DependsOn: []string{"a"}},
	}})
	if err != nil {
		t.Fatalf("BuildDAG() error: %v", err)
	}

	var executions atomic.Int32
	scheduler := NewScheduler(1, time.Second, time.Second,
		func(_ context.Context, task TaskDef, _ ExecutionContext, _ chan<- types.ExecutionEvent) types.TaskResult {
			executions.Add(1)
			return types.TaskResult{ExecutorID: task.ID, TaskID: task.ID, Success: true}
		}, testSchedulerLogger()).
		WithAfterExecute(func(_ context.Context, task TaskDef, _ types.TaskResult) (TaskResultAction, error) {
			if task.ID == "a" {
				return TaskResultRetryWait, nil
			}
			return TaskResultSuccess, nil
		})

	results, runErr := scheduler.Run(context.Background(), dag, make(chan types.ExecutionEvent, 2))
	if !errors.Is(runErr, ErrRetryWaiting) {
		t.Fatalf("Run() error = %v, want ErrRetryWaiting", runErr)
	}
	if executions.Load() != 1 || len(results) != 1 || results[0].TaskID != "a" {
		t.Fatalf("executions/results = %d/%v, want only task a", executions.Load(), results)
	}
	if _, ok := dag.Nodes["a"]; !ok {
		t.Fatal("retry-wait task a was removed from DAG")
	}
	if dag.Nodes["b"].InDegree != 1 {
		t.Fatalf("task b indegree = %d, want 1", dag.Nodes["b"].InDegree)
	}
}

func testSchedulerLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func waitForAtomicValue(t *testing.T, value *atomic.Int32, want int) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if value.Load() == int32(want) {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("value = %d, want %d", value.Load(), want)
}
