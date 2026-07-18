package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/nexus-ops/nexus-ops/pkg/types"
)

// ExecutorFunc 是调度器执行任务所使用的函数签名。
type ExecutorFunc func(ctx context.Context, task TaskDef, events chan<- types.ExecutionEvent) types.TaskResult

// BeforeExecuteFunc 在任务交给执行器前运行。它用于完成 PREPARED attempt 与
// 任务 RUNNING 状态的原子持久化；返回错误时不得启动进程。
type BeforeExecuteFunc func(ctx context.Context, task TaskDef) error

// BeforeLaunchFunc 是 exec.Start 前的最后一条持久化门槛。
type BeforeLaunchFunc func(ctx context.Context, task *TaskDef) error

// TaskResultAction 是 Engine 持久化一次结果后对 DAG 的决定。
type TaskResultAction int

const (
	TaskResultSuccess TaskResultAction = iota
	TaskResultRetryWait
	TaskResultFailure
)

// AfterExecuteFunc 必须先持久化 attempt 终态和任务汇总状态，再允许 Scheduler
// 推进依赖。RETRY_WAIT 不解锁下游、不修改旧 attempt。
type AfterExecuteFunc func(ctx context.Context, task TaskDef, result types.TaskResult) (TaskResultAction, error)

// ErrRetryWaiting 表示该轮 DAG 已安全暂停等待持久化重试计划，不是工作流失败。
var ErrRetryWaiting = errors.New("orchestrator: task retry waiting")

// Scheduler 使用有界 goroutine 池管理任务并发执行。
type Scheduler struct {
	maxConcurrent int
	workflowID    string
	globalSlots   *TaskSlotLimiter
	workflowTO    time.Duration
	taskTO        time.Duration
	execFn        ExecutorFunc
	beforeExecute BeforeExecuteFunc
	beforeLaunch  BeforeLaunchFunc
	afterExecute  AfterExecuteFunc
	logger        *slog.Logger
}

func NewScheduler(maxConcurrent int, workflowTimeout, taskTimeout time.Duration, execFn ExecutorFunc, logger *slog.Logger) *Scheduler {
	return &Scheduler{maxConcurrent: maxConcurrent, workflowTO: workflowTimeout, taskTO: taskTimeout, execFn: execFn, logger: logger}
}

func (s *Scheduler) WithBeforeExecute(fn BeforeExecuteFunc) *Scheduler {
	clone := *s
	clone.beforeExecute = fn
	return &clone
}

func (s *Scheduler) WithBeforeLaunch(fn BeforeLaunchFunc) *Scheduler {
	clone := *s
	clone.beforeLaunch = fn
	return &clone
}

func (s *Scheduler) WithAfterExecute(fn AfterExecuteFunc) *Scheduler {
	clone := *s
	clone.afterExecute = fn
	return &clone
}

// WithWorkflowID annotates global slot acquisition. It has no persistence or
// distributed-claim meaning; it only scopes round-robin fairness in this
// single Engine process.
func (s *Scheduler) WithWorkflowID(workflowID string) *Scheduler {
	clone := *s
	clone.workflowID = workflowID
	return &clone
}

// WithGlobalTaskSlots applies a shared cross-workflow task limit. The local
// Scheduler maxConcurrent continues to be the per-workflow cap.
func (s *Scheduler) WithGlobalTaskSlots(slots *TaskSlotLimiter) *Scheduler {
	clone := *s
	clone.globalSlots = slots
	return &clone
}

// WithWorkflowDeadline converts an absolute persisted deadline to a per-run
// timeout so recovery and delayed retry never reset the workflow budget.
func (s *Scheduler) WithWorkflowDeadline(deadline time.Time, now func() time.Time) *Scheduler {
	clone := *s
	if !deadline.IsZero() {
		if now == nil {
			now = time.Now
		}
		clone.workflowTO = deadline.Sub(now())
	}
	return &clone
}

// Run 执行 DAG。失败保持既有“取消整个工作流”语义；可重试失败则等待 Engine
// 在将 attempt 终态与 RETRY_WAIT 原子写入后，安全暂停本次 DAG。
func (s *Scheduler) Run(ctx context.Context, dag *DAG, events chan<- types.ExecutionEvent) ([]types.TaskResult, error) {
	if s.maxConcurrent <= 0 {
		return nil, errors.New("orchestrator: max concurrent must be positive")
	}
	if s.workflowTO <= 0 {
		return nil, fmt.Errorf("workflow timed out: %w", context.DeadlineExceeded)
	}
	ctx, cancel := context.WithTimeout(ctx, s.workflowTO)
	defer cancel()

	type scheduledResult struct {
		result types.TaskResult
		action TaskResultAction
		err    error
	}
	sem := make(chan struct{}, s.maxConcurrent)
	resultChan := make(chan scheduledResult, len(dag.Nodes))
	var results []types.TaskResult
	var wg sync.WaitGroup
	inFlight := 0
	waitingRetry := false

	finish := func(task TaskDef, result types.TaskResult) scheduledResult {
		action := TaskResultFailure
		if s.afterExecute != nil {
			var err error
			action, err = s.afterExecute(ctx, task, result)
			if err != nil {
				return scheduledResult{result: result, action: TaskResultFailure, err: err}
			}
		} else if result.Success {
			action = TaskResultSuccess
		}
		return scheduledResult{result: result, action: action}
	}

	dispatch := func(taskIDs []string) {
		if waitingRetry {
			return
		}
		for _, id := range taskIDs {
			node, ok := dag.Nodes[id]
			if !ok {
				continue
			}
			task := node.Task
			inFlight++
			wg.Add(1)
			go func(t TaskDef) {
				defer wg.Done()
				select {
				case sem <- struct{}{}:
					defer func() { <-sem }()
				case <-ctx.Done():
					resultChan <- finish(t, failedBeforeExecution(t.ID, ctx.Err()))
					return
				}
				if s.globalSlots != nil {
					if err := s.globalSlots.Acquire(ctx, s.workflowID); err != nil {
						resultChan <- finish(t, failedBeforeExecution(t.ID, err))
						return
					}
					defer func() {
						s.globalSlots.Release()
					}()
				}
				if s.beforeExecute != nil {
					if err := s.beforeExecute(ctx, t); err != nil {
						resultChan <- finish(t, types.TaskResult{ExecutorID: t.ID, TaskID: t.ID, Error: fmt.Sprintf("task start gate: %v", err), FailureKind: types.TaskFailureStatePersistence})
						return
					}
				}
				if err := ctx.Err(); err != nil {
					resultChan <- finish(t, failedBeforeExecution(t.ID, err))
					return
				}
				effectiveTO := s.taskTO
				if t.Timeout != nil {
					effectiveTO = *t.Timeout
				}
				taskCtx, taskCancel := context.WithTimeout(ctx, effectiveTO)
				defer taskCancel()
				if s.beforeLaunch != nil {
					if err := s.beforeLaunch(taskCtx, &t); err != nil {
						resultChan <- finish(t, types.TaskResult{ExecutorID: t.ID, TaskID: t.ID, Error: fmt.Sprintf("task attempt launch gate: %v", err), FailureKind: types.TaskFailureStatePersistence})
						return
					}
				}
				if err := taskCtx.Err(); err != nil {
					resultChan <- finish(t, failedBeforeExecution(t.ID, err))
					return
				}
				s.logger.Info("task dispatched", "task", t.ID, "timeout", effectiveTO)
				resultChan <- finish(t, s.execFn(taskCtx, t, events))
			}(task)
		}
	}

	dispatch(dag.Ready())
	for !dag.Done() || inFlight > 0 {
		if waitingRetry && inFlight == 0 {
			return results, ErrRetryWaiting
		}
		select {
		case completed := <-resultChan:
			res := completed.result
			results = append(results, res)
			inFlight--
			s.logger.Info("task completed", "task", res.TaskID, "success", res.Success, "duration", res.Duration)
			if completed.err != nil {
				cancel()
				wg.Wait()
				return results, fmt.Errorf("persist task %q result: %w", res.TaskID, completed.err)
			}
			if completed.action == TaskResultRetryWait {
				waitingRetry = true
				continue
			}
			if completed.action != TaskResultSuccess {
				cancel()
				wg.Wait()
				for len(resultChan) > 0 {
					results = append(results, (<-resultChan).result)
				}
				return results, fmt.Errorf("task %q failed: %s", res.TaskID, res.Error)
			}
			unblocked, err := dag.MarkDone(res.TaskID)
			if err != nil {
				cancel()
				return results, err
			}
			dispatch(unblocked)
		case <-ctx.Done():
			wg.Wait()
			for len(resultChan) > 0 {
				results = append(results, (<-resultChan).result)
			}
			return results, fmt.Errorf("workflow timed out: %w", ctx.Err())
		}
	}
	wg.Wait()
	return results, nil
}

func failedBeforeExecution(taskID string, err error) types.TaskResult {
	kind := types.TaskFailureCancelled
	if errors.Is(err, context.DeadlineExceeded) {
		kind = types.TaskFailureTimeout
	}
	return types.TaskResult{ExecutorID: taskID, TaskID: taskID, Error: err.Error(), FailureKind: kind}
}
