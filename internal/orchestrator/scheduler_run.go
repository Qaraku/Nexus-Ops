package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/nexus-ops/nexus-ops/pkg/types"
)

type scheduledResult struct {
	result types.TaskResult
	action TaskResultAction
	err    error
}

// schedulerRun owns the mutable state of one Scheduler.Run call. Ready tasks
// stay queued here until local concurrency is available, so a wide DAG cannot
// create an unbounded number of blocked task goroutines.
type schedulerRun struct {
	scheduler *Scheduler
	ctx       context.Context
	cancel    context.CancelFunc
	dag       *DAG
	events    chan<- types.ExecutionEvent

	resultChan chan scheduledResult
	wg         sync.WaitGroup
	ready      []string
	results    []types.TaskResult
	inFlight   int

	waitingRetry  bool
	deferredRetry bool
}

func newSchedulerRun(s *Scheduler, ctx context.Context, cancel context.CancelFunc, dag *DAG, events chan<- types.ExecutionEvent) *schedulerRun {
	return &schedulerRun{
		scheduler:     s,
		ctx:           ctx,
		cancel:        cancel,
		dag:           dag,
		events:        events,
		resultChan:    make(chan scheduledResult, len(dag.Nodes)),
		ready:         make([]string, 0, len(dag.Nodes)),
		results:       make([]types.TaskResult, 0, len(dag.Nodes)),
		deferredRetry: len(s.deferredTasks) > 0,
	}
}

func (r *schedulerRun) run() ([]types.TaskResult, error) {
	r.enqueue(r.dag.Ready())
	r.dispatchReady()

	for !r.dag.Done() || r.inFlight > 0 {
		if (r.waitingRetry || r.deferredRetry) && r.inFlight == 0 {
			return r.results, ErrRetryWaiting
		}
		if r.inFlight == 0 {
			return r.results, errorsForStalledDAG(r.dag, len(r.ready))
		}

		select {
		case completed := <-r.resultChan:
			if err := r.accept(completed); err != nil {
				return r.results, err
			}
		case <-r.ctx.Done():
			r.wg.Wait()
			r.drainResults()
			return r.results, fmt.Errorf("workflow timed out: %w", r.ctx.Err())
		}
	}

	r.wg.Wait()
	return r.results, nil
}

func (r *schedulerRun) enqueue(taskIDs []string) {
	if r.waitingRetry || len(taskIDs) == 0 {
		return
	}
	for _, taskID := range taskIDs {
		if _, deferred := r.scheduler.deferredTasks[taskID]; deferred {
			continue
		}
		r.ready = append(r.ready, taskID)
	}
}

// dispatchReady starts only enough task goroutines to fill the per-workflow
// concurrency budget. Remaining ready tasks stay as cheap queue entries.
func (r *schedulerRun) dispatchReady() {
	for !r.waitingRetry && r.inFlight < r.scheduler.maxConcurrent && len(r.ready) > 0 {
		id := r.ready[0]
		r.ready = r.ready[1:]
		node, ok := r.dag.Nodes[id]
		if !ok {
			continue
		}
		task := node.Task
		r.inFlight++
		r.wg.Add(1)
		go func(task TaskDef) {
			defer r.wg.Done()
			r.resultChan <- r.execute(task)
		}(task)
	}
}

func (r *schedulerRun) execute(task TaskDef) scheduledResult {
	s := r.scheduler
	if s.globalSlots != nil {
		if err := s.globalSlots.Acquire(r.ctx, s.workflowID); err != nil {
			return r.finish(task, failedBeforeExecution(task.ID, err))
		}
		defer s.globalSlots.Release()
	}

	if s.beforeExecute != nil {
		if err := s.beforeExecute(r.ctx, task); err != nil {
			return r.finish(task, failedPersistenceGate(task.ID, "task start gate", err))
		}
	}
	if err := r.ctx.Err(); err != nil {
		return r.finish(task, failedBeforeExecution(task.ID, err))
	}

	effectiveTO := s.taskTO
	if task.Timeout != nil {
		effectiveTO = *task.Timeout
	}
	taskCtx, taskCancel := context.WithTimeout(r.ctx, effectiveTO)
	defer taskCancel()

	var execution ExecutionContext
	if s.beforeLaunch != nil {
		var err error
		execution, err = s.beforeLaunch(taskCtx, task)
		if err != nil {
			return r.finish(task, failedPersistenceGate(task.ID, "task attempt launch gate", err))
		}
	}
	if err := taskCtx.Err(); err != nil {
		return r.finish(task, failedBeforeExecution(task.ID, err))
	}

	s.logger.Info("task dispatched", "task", task.ID, "timeout", effectiveTO)
	return r.finish(task, s.execFn(taskCtx, task, execution, r.events))
}

func (r *schedulerRun) finish(task TaskDef, result types.TaskResult) scheduledResult {
	action := TaskResultFailure
	if r.scheduler.afterExecute != nil {
		var err error
		action, err = r.scheduler.afterExecute(r.ctx, task, result)
		if err != nil {
			return scheduledResult{result: result, action: TaskResultFailure, err: err}
		}
	} else if result.Success {
		action = TaskResultSuccess
	}
	return scheduledResult{result: result, action: action}
}

func (r *schedulerRun) accept(completed scheduledResult) error {
	res := completed.result
	r.results = append(r.results, res)
	r.inFlight--
	r.scheduler.logger.Info("task completed", "task", res.TaskID, "success", res.Success, "duration", res.Duration)

	if completed.err != nil {
		r.stopAndDrain()
		return fmt.Errorf("persist task %q result: %w", res.TaskID, completed.err)
	}
	if completed.action == TaskResultRetryWait {
		r.waitingRetry = true
		return nil
	}
	if completed.action != TaskResultSuccess {
		r.stopAndDrain()
		return fmt.Errorf("task %q failed: %s", res.TaskID, res.Error)
	}

	unblocked, err := r.dag.MarkDone(res.TaskID)
	if err != nil {
		r.stopAndDrain()
		return err
	}
	r.enqueue(unblocked)
	r.dispatchReady()
	return nil
}

func (r *schedulerRun) stopAndDrain() {
	r.cancel()
	r.wg.Wait()
	r.drainResults()
}

func (r *schedulerRun) drainResults() {
	for len(r.resultChan) > 0 {
		r.results = append(r.results, (<-r.resultChan).result)
	}
}

func errorsForStalledDAG(dag *DAG, queued int) error {
	return fmt.Errorf("orchestrator: scheduler stalled with %d DAG nodes and %d queued tasks", len(dag.Nodes), queued)
}

func failedPersistenceGate(taskID, gate string, err error) types.TaskResult {
	kind := types.TaskFailureStatePersistence
	if errors.Is(err, context.Canceled) {
		kind = types.TaskFailureCancelled
	}
	return types.TaskResult{
		ExecutorID:  taskID,
		TaskID:      taskID,
		Error:       fmt.Sprintf("%s: %v", gate, err),
		FailureKind: kind,
	}
}

func failedBeforeExecution(taskID string, err error) types.TaskResult {
	kind := types.TaskFailureCancelled
	if errors.Is(err, context.DeadlineExceeded) {
		kind = types.TaskFailureTimeout
	}
	errMsg := ""
	if err != nil {
		errMsg = err.Error()
	}
	return types.TaskResult{ExecutorID: taskID, TaskID: taskID, Error: errMsg, FailureKind: kind}
}
