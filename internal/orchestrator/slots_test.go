package orchestrator

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nexus-ops/nexus-ops/pkg/types"
)

func TestTaskSlotLimiter_RotatesAcrossWaitingWorkflows(t *testing.T) {
	limiter, err := NewTaskSlotLimiter(1)
	if err != nil {
		t.Fatalf("NewTaskSlotLimiter() error: %v", err)
	}
	if err := limiter.Acquire(context.Background(), "workflow-a"); err != nil {
		t.Fatalf("initial Acquire() error: %v", err)
	}

	aResult, aRelease := acquireInBackground(limiter, "workflow-a")
	waitForSlots(t, limiter, 1, 1)
	bResult, bRelease := acquireInBackground(limiter, "workflow-b")
	waitForSlots(t, limiter, 1, 2)

	// A already owns the running slot and has another task waiting. Releasing A
	// must give B the next turn instead of allowing the wide A DAG to monopolise
	// the sole global slot.
	limiter.Release()
	if err := <-bResult; err != nil {
		t.Fatalf("workflow-b Acquire() error: %v", err)
	}
	select {
	case err := <-aResult:
		t.Fatalf("workflow-a was granted again before workflow-b: %v", err)
	default:
	}

	close(bRelease)
	if err := <-aResult; err != nil {
		t.Fatalf("workflow-a queued Acquire() error: %v", err)
	}
	close(aRelease)
	waitForSlots(t, limiter, 0, 0)
}

func TestTaskSlotLimiter_CancelledWaiterDoesNotConsumeSlot(t *testing.T) {
	limiter, err := NewTaskSlotLimiter(1)
	if err != nil {
		t.Fatalf("NewTaskSlotLimiter() error: %v", err)
	}
	if err := limiter.Acquire(context.Background(), "workflow-a"); err != nil {
		t.Fatalf("initial Acquire() error: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() { result <- limiter.Acquire(ctx, "workflow-b") }()
	waitForSlots(t, limiter, 1, 1)
	cancel()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled Acquire() error = %v, want context.Canceled", err)
	}
	waitForSlots(t, limiter, 1, 0)
	limiter.Release()
	waitForSlots(t, limiter, 0, 0)
}

func TestSchedulersShareGlobalTaskLimit(t *testing.T) {
	limiter, err := NewTaskSlotLimiter(2)
	if err != nil {
		t.Fatalf("NewTaskSlotLimiter() error: %v", err)
	}
	var current, peak atomic.Int64
	execFn := func(ctx context.Context, task TaskDef, _ ExecutionContext, _ chan<- types.ExecutionEvent) types.TaskResult {
		running := current.Add(1)
		for {
			observed := peak.Load()
			if running <= observed || peak.CompareAndSwap(observed, running) {
				break
			}
		}
		select {
		case <-time.After(30 * time.Millisecond):
		case <-ctx.Done():
		}
		current.Add(-1)
		return types.TaskResult{ExecutorID: task.ID, TaskID: task.ID, Success: ctx.Err() == nil}
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	newScheduler := func(workflowID string) *Scheduler {
		return NewScheduler(2, time.Second, time.Second, execFn, logger).
			WithWorkflowID(workflowID).
			WithGlobalTaskSlots(limiter)
	}
	newDAG := func(prefix string) *DAG {
		dag, buildErr := BuildDAG(WorkflowDef{Tasks: []TaskDef{
			{ID: prefix + "-1", Script: "true"},
			{ID: prefix + "-2", Script: "true"},
		}})
		if buildErr != nil {
			t.Fatalf("BuildDAG() error: %v", buildErr)
		}
		return dag
	}

	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for _, run := range []struct {
		scheduler *Scheduler
		dag       *DAG
	}{{newScheduler("workflow-a"), newDAG("a")}, {newScheduler("workflow-b"), newDAG("b")}} {
		wg.Add(1)
		go func(run struct {
			scheduler *Scheduler
			dag       *DAG
		}) {
			defer wg.Done()
			_, runErr := run.scheduler.Run(context.Background(), run.dag, make(chan types.ExecutionEvent, 8))
			errs <- runErr
		}(run)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("Scheduler.Run() error: %v", err)
		}
	}
	if got := peak.Load(); got > 2 {
		t.Fatalf("global peak concurrency = %d, want <= 2", got)
	}
	waitForSlots(t, limiter, 0, 0)
}

func acquireInBackground(limiter *TaskSlotLimiter, workflowID string) (<-chan error, chan<- struct{}) {
	result := make(chan error, 1)
	release := make(chan struct{})
	go func() {
		if err := limiter.Acquire(context.Background(), workflowID); err != nil {
			result <- err
			return
		}
		result <- nil
		<-release
		limiter.Release()
	}()
	return result, release
}

func waitForSlots(t *testing.T, limiter *TaskSlotLimiter, inUse, waiting int) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		snapshot := limiter.Snapshot()
		if snapshot.InUse == inUse && snapshot.Waiting == waiting {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("task slots = %+v, want in_use=%d waiting=%d", limiter.Snapshot(), inUse, waiting)
}
