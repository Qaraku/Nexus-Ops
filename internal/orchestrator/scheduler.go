package orchestrator

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/nexus-ops/nexus-ops/pkg/types"
)

// ExecutorFunc 是调度器执行任务所使用的函数签名。
// 它接收 context（用于取消/超时）、任务定义和事件通道，
// 并返回最终的 TaskResult。
type ExecutorFunc func(ctx context.Context, task TaskDef, events chan<- types.ExecutionEvent) types.TaskResult

// Scheduler 使用有界 goroutine 池管理任务并发执行。
// 它在 DAG 上调度就绪任务、遵循依赖约束，并通过通道汇总结果。
type Scheduler struct {
	maxConcurrent int
	workflowTO    time.Duration
	taskTO        time.Duration
	execFn        ExecutorFunc
	logger        *slog.Logger
}

// NewScheduler 创建调度器。
// 参数包含并发上限、工作流超时、任务默认超时和执行函数。
func NewScheduler(maxConcurrent int, workflowTimeout, taskTimeout time.Duration, execFn ExecutorFunc, logger *slog.Logger) *Scheduler {
	return &Scheduler{
		maxConcurrent: maxConcurrent,
		workflowTO:    workflowTimeout,
		taskTO:        taskTimeout,
		execFn:        execFn,
		logger:        logger,
	}
}

// Run 执行完整工作流 DAG。
// 它返回所有任务结果，并将执行事件写入传入的事件通道；
// 事件通道的关闭由调用方负责，本函数不会关闭该通道。
//
// 并发模型：
//   - 使用信号量（带缓冲通道）限制活跃 goroutine 数量。
//   - Fan-out：每个就绪任务以独立 goroutine 方式下发。
//   - Fan-in：所有 goroutine 将结果写入同一个 resultChan。
//   - Context：工作流级超时会级联取消所有任务。
//   - 任务超时：每个任务使用独立超时上下文（节点覆盖优先于默认值）。
func (s *Scheduler) Run(ctx context.Context, dag *DAG, events chan<- types.ExecutionEvent) ([]types.TaskResult, error) {
	ctx, cancel := context.WithTimeout(ctx, s.workflowTO)
	defer cancel()

	sem := make(chan struct{}, s.maxConcurrent) // 信号量用于背压控制
	resultChan := make(chan types.TaskResult, len(dag.Nodes))
	var results []types.TaskResult

	var wg sync.WaitGroup
	var mu sync.Mutex // 保护 DAG 变更（MarkDone）

	// dispatch 为当前所有就绪任务启动 goroutine。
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

				// 获取信号量槽位（背压控制）。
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

	// 初始下发：分派所有入度为 0 的就绪任务。
	dispatch(dag.Ready())

	// 汇聚循环：收集结果并解锁下游任务。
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
				// 任一任务失败时，取消整个工作流。
				cancel()
				s.logger.Error("task failed, cancelling workflow",
					"task", res.TaskID,
					"error", res.Error,
				)
				// 等待已启动任务退出后，回收 resultChan 中残留结果。
				wg.Wait()
				for len(resultChan) > 0 {
					results = append(results, <-resultChan)
				}
				return results, fmt.Errorf("task %q failed: %s", res.TaskID, res.Error)
			}

			// 解锁下游任务。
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
