package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/nexus-ops/nexus-ops/pkg/types"
)

// ExecutionContext identifies one concrete runtime attempt without polluting
// the immutable task definition passed through the DAG.
type ExecutionContext struct {
	WorkflowID string
	AttemptID  string
}

// ExecutorFunc executes one task and may stream execution events while it runs.
type ExecutorFunc func(ctx context.Context, task TaskDef, execution ExecutionContext, events chan<- types.ExecutionEvent) types.TaskResult

// BeforeExecuteFunc runs after capacity is reserved but before task-specific
// launch preparation begins. Returning an error prevents executor launch.
type BeforeExecuteFunc func(ctx context.Context, task TaskDef) error

// BeforeLaunchFunc is the final gate before ExecutorFunc may produce external
// side effects. It returns the runtime identity for this concrete attempt.
type BeforeLaunchFunc func(ctx context.Context, task TaskDef) (ExecutionContext, error)

// TaskResultAction tells Scheduler whether a completed task unlocks the DAG,
// pauses the run for retry, or terminates the run as a failure.
type TaskResultAction int

const (
	TaskResultSuccess TaskResultAction = iota
	TaskResultRetryWait
	TaskResultFailure
)

// AfterExecuteFunc classifies a task result before Scheduler mutates DAG state.
// Returning TaskResultSuccess permits dependency progress; RetryWait pauses new
// dispatch; any error terminates the run.
type AfterExecuteFunc func(ctx context.Context, task TaskDef, result types.TaskResult) (TaskResultAction, error)

// ErrRetryWaiting reports that this DAG run paused with durable retry work pending.
var ErrRetryWaiting = errors.New("orchestrator: task retry waiting")

// Scheduler is reusable scheduling configuration. Each Run creates isolated
// run state for one mutable DAG execution.
type Scheduler struct {
	// Concurrency and shared capacity.
	maxConcurrent int
	workflowID    string
	globalSlots   *TaskSlotLimiter

	// Time budgets.
	workflowTO time.Duration
	taskTO     time.Duration

	// Execution protocol.
	execFn        ExecutorFunc
	beforeExecute BeforeExecuteFunc
	beforeLaunch  BeforeLaunchFunc
	afterExecute  AfterExecuteFunc
	deferredTasks map[string]struct{}

	logger *slog.Logger
}

// NewScheduler creates reusable scheduling configuration. maxConcurrent bounds
// task goroutines launched by each Run, while globalSlots may impose a tighter
// cross-workflow limit later.
func NewScheduler(maxConcurrent int, workflowTimeout, taskTimeout time.Duration, execFn ExecutorFunc, logger *slog.Logger) *Scheduler {
	if logger == nil {
		logger = slog.Default()
	}
	return &Scheduler{
		maxConcurrent: maxConcurrent,
		workflowTO:    workflowTimeout,
		taskTO:        taskTimeout,
		execFn:        execFn,
		logger:        logger,
	}
}

// WithBeforeExecute returns a shallow Scheduler clone with the supplied gate.
func (s *Scheduler) WithBeforeExecute(fn BeforeExecuteFunc) *Scheduler {
	clone := *s
	clone.beforeExecute = fn
	return &clone
}

// WithBeforeLaunch returns a shallow Scheduler clone with the supplied launch gate.
func (s *Scheduler) WithBeforeLaunch(fn BeforeLaunchFunc) *Scheduler {
	clone := *s
	clone.beforeLaunch = fn
	return &clone
}

// WithAfterExecute returns a shallow Scheduler clone with the supplied result hook.
func (s *Scheduler) WithAfterExecute(fn AfterExecuteFunc) *Scheduler {
	clone := *s
	clone.afterExecute = fn
	return &clone
}

// WithDeferredTasks excludes durable retry waits from this run's ready queue.
// They remain in the DAG as dependency blockers, and Run returns
// ErrRetryWaiting after all executable work in this fragment drains.
func (s *Scheduler) WithDeferredTasks(taskIDs []string) *Scheduler {
	clone := *s
	if len(taskIDs) == 0 {
		clone.deferredTasks = nil
		return &clone
	}
	clone.deferredTasks = make(map[string]struct{}, len(taskIDs))
	for _, taskID := range taskIDs {
		if taskID != "" {
			clone.deferredTasks[taskID] = struct{}{}
		}
	}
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
// maxConcurrent value remains the per-workflow bound.
func (s *Scheduler) WithGlobalTaskSlots(slots *TaskSlotLimiter) *Scheduler {
	clone := *s
	clone.globalSlots = slots
	return &clone
}

// WithWorkflowDeadline converts an absolute persisted deadline into the
// remaining budget for this run, so recovery cannot reset workflow timeout.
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

// Run consumes a mutable DAG until every task succeeds, a task fails, the
// context expires, or AfterExecute requests WAITING_RETRY. Successful tasks are
// removed from the DAG and may unlock downstream tasks.
func (s *Scheduler) Run(ctx context.Context, dag *DAG, events chan<- types.ExecutionEvent) ([]types.TaskResult, error) {
	if s == nil {
		return nil, errors.New("orchestrator: scheduler is nil")
	}
	if dag == nil {
		return nil, errors.New("orchestrator: DAG is nil")
	}
	if s.maxConcurrent <= 0 {
		return nil, errors.New("orchestrator: max concurrent must be positive")
	}
	if s.workflowTO <= 0 {
		return nil, fmt.Errorf("workflow timed out: %w", context.DeadlineExceeded)
	}
	if s.execFn == nil {
		return nil, errors.New("orchestrator: executor function is required")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	configured := s
	if s.logger == nil {
		clone := *s
		clone.logger = slog.Default()
		configured = &clone
	}

	runCtx, cancel := context.WithTimeout(ctx, configured.workflowTO)
	defer cancel()
	return newSchedulerRun(configured, runCtx, cancel, dag, events).run()
}
