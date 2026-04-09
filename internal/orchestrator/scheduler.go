package orchestrator

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/nexus-ops/nexus-ops/pkg/types"
)

// ExecutorFunc is the function signature that the scheduler uses to execute
// a given task. It receives a context (for cancellation/timeout), the task
// definition, and an event channel to stream execution events.
// It returns the final TaskResult.
type ExecutorFunc func(ctx context.Context, task TaskDef, events chan<- types.ExecutionEvent) types.TaskResult

// Scheduler manages concurrent task execution with a bounded goroutine pool.
// It processes a DAG by dispatching ready tasks, respecting dependencies, and
// collecting results via channels.
type Scheduler struct {
	maxConcurrent int
	workflowTO    time.Duration
	taskTO        time.Duration
	execFn        ExecutorFunc
	logger        *slog.Logger
}

// NewScheduler creates a scheduler with the given concurrency limit,
// per-workflow timeout, default per-task timeout, and executor function.
func NewScheduler(maxConcurrent int, workflowTimeout, taskTimeout time.Duration, execFn ExecutorFunc, logger *slog.Logger) *Scheduler {
	return &Scheduler{
		maxConcurrent: maxConcurrent,
		workflowTO:    workflowTimeout,
		taskTO:        taskTimeout,
		execFn:        execFn,
		logger:        logger,
	}
}

// Run executes a full workflow DAG. It returns all task results and streams
// execution events on the provided event channel. The event channel is
// closed when the workflow completes.
//
// Concurrency model:
//   - A semaphore (buffered channel) bounds the number of active goroutines.
//   - Fan-out: each ready task is dispatched as an independent goroutine.
//   - Fan-in: all goroutines write results to a single resultChan.
//   - Context: a per-workflow timeout context cascades cancellation to all tasks.
//   - Per-task timeout: each task is executed with its own timeout context
//     (node override > scheduler default).
func (s *Scheduler) Run(ctx context.Context, dag *DAG, events chan<- types.ExecutionEvent) ([]types.TaskResult, error) {
	ctx, cancel := context.WithTimeout(ctx, s.workflowTO)
	defer cancel()

	sem := make(chan struct{}, s.maxConcurrent) // Semaphore for backpressure
	resultChan := make(chan types.TaskResult, len(dag.Nodes))
	var results []types.TaskResult

	var wg sync.WaitGroup
	var mu sync.Mutex // Guards DAG mutations (MarkDone)

	// dispatch launches goroutines for all currently-ready tasks.
	dispatch := func(taskIDs []string) {
		for _, id := range taskIDs {
			node, ok := dag.Nodes[id]
			if !ok {
				continue
			}
			task := node.Task
			wg.Add(1)

			go func(t TaskDef) {
				defer wg.Done()

				// Acquire semaphore slot (backpressure).
				select {
				case sem <- struct{}{}:
					defer func() { <-sem }()
				case <-ctx.Done():
					resultChan <- types.TaskResult{
						ExecutorID: t.ID,
						TaskID:     t.ID,
						Success:    false,
						Error:      ctx.Err().Error(),
					}
					return
				}

				effectiveTO := s.taskTO
				if t.Timeout != nil {
					effectiveTO = *t.Timeout
				}
				taskCtx, taskCancel := context.WithTimeout(ctx, effectiveTO)
				defer taskCancel()

				s.logger.Info("task dispatched",
					"task", t.ID,
					"type", t.Type,
					"timeout", effectiveTO,
				)
				res := s.execFn(taskCtx, t, events)
				resultChan <- res
			}(task)
		}
	}

	// Seed: dispatch all initially-ready tasks (in-degree == 0).
	dispatch(dag.Ready())

	// Collection loop: gather results and unblock downstream tasks.
	pending := len(dag.Nodes)
	for pending > 0 {
		select {
		case res := <-resultChan:
			results = append(results, res)
			pending--

			s.logger.Info("task completed",
				"task", res.TaskID,
				"success", res.Success,
				"duration", res.Duration,
			)

			if !res.Success {
				// On failure, cancel the entire workflow.
				cancel()
				s.logger.Error("task failed, cancelling workflow",
					"task", res.TaskID,
					"error", res.Error,
				)
				// Drain remaining in-flight results.
				wg.Wait()
				for len(resultChan) > 0 {
					results = append(results, <-resultChan)
				}
				return results, fmt.Errorf("task %q failed: %s", res.TaskID, res.Error)
			}

			// Unblock downstream tasks.
			mu.Lock()
			unblocked, err := dag.MarkDone(res.TaskID)
			mu.Unlock()
			if err != nil {
				cancel()
				return results, err
			}
			dispatch(unblocked)

		case <-ctx.Done():
			wg.Wait()
			for len(resultChan) > 0 {
				results = append(results, <-resultChan)
			}
			return results, fmt.Errorf("workflow timed out: %w", ctx.Err())
		}
	}

	wg.Wait()
	return results, nil
}
