// Package engine 负责将 orchestrator、task executor 与 tool registry 组装为统一协调组件。
// 它管理多个并发工作流的生命周期，并将状态持久化委托给 repository.Store，
// 而不是依赖内存中的工作流映射。
package engine

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nexus-ops/nexus-ops/internal/config"
	"github.com/nexus-ops/nexus-ops/internal/executor"
	"github.com/nexus-ops/nexus-ops/internal/observability"
	"github.com/nexus-ops/nexus-ops/internal/orchestrator"
	"github.com/nexus-ops/nexus-ops/internal/repository"
	repoinmemory "github.com/nexus-ops/nexus-ops/internal/repository/inmemory"
	"github.com/nexus-ops/nexus-ops/pkg/types"
)

var (
	errStateStoreNotConfigured = errors.New("engine: repository store is not configured")
	// ErrShuttingDown 表示 Engine 已停止接收新工作流。
	ErrShuttingDown = errors.New("engine: shutting down")
)

const maxWorkflowYAMLBytes = 1 << 20 // 1MB 硬上限，防御超大 YAML 攻击

const defaultMaxLogBytesPerAttempt = 4 << 20

const (
	initialPersistMaxAttempts  = 16
	stateTransitionMaxAttempts = 5
)

// WorkflowState 表示工作流执行状态的快照视图。
type WorkflowState struct {
	ID      string
	Status  types.WorkflowStatus
	Results []types.TaskResult
	Error   string
}

// Engine 是系统顶层协调器，负责工作流提交、事件分发与生命周期状态持久化。
type Engine struct {
	scheduler       *orchestrator.Scheduler
	stateStore      repository.Store
	metrics         *observability.EngineMetrics
	logger          *slog.Logger
	cfg             config.OrchestratorConfig
	globalTaskSlots *orchestrator.TaskSlotLimiter
	executionCfg    config.ExecutionConfig
	subscribers     *subscriberHub

	// lifecycleCtx 是所有工作流运行上下文的共同父级。关闭 Engine 时取消它，
	// 已启动的执行器可收到取消并回收进程组。
	lifecycleCtx    context.Context
	lifecycleCancel context.CancelFunc

	// submitMu 只在关闭与提交切换期间协调，不会把正常并发提交串行化。
	submitMu  sync.RWMutex
	accepting bool

	runsMu sync.Mutex
	runs   map[string]context.CancelFunc
	runWG  sync.WaitGroup

	shutdownOnce   sync.Once
	shutdownDone   chan struct{}
	lastWorkflowID atomic.Int64
	lastAttemptID  atomic.Int64

	instanceID string
	now        func() time.Time
	random     func() float64

	attemptsMu sync.RWMutex
	// activeAttempts 只保存当前进程中正在调度的 attempt ID；数据库仍是事实来源。
	activeAttempts map[string]map[string]string
	logsMu         sync.Mutex
	attemptLogs    map[string]*attemptLogBudget

	startupErr error
}

// attemptLogBudget limits durable event content independently for every
// immutable execution attempt. It intentionally survives removal from
// activeAttempts until the workflow event fan-out has fully drained.
type attemptLogBudget struct {
	workflowID string
	usedBytes  int
	truncated  bool
}

// Option 用于注入 Engine 的确定性依赖；主要服务于重试退避和恢复测试。
type Option func(*Engine)

// WithClock 注入 UTC 时钟。生产默认使用系统时钟。
func WithClock(now func() time.Time) Option {
	return func(e *Engine) {
		if now != nil {
			e.now = now
		}
	}
}

// WithRetryRandom 注入 [0,1] 随机源，便于确定性验证抖动边界。
func WithRetryRandom(random func() float64) Option {
	return func(e *Engine) {
		if random != nil {
			e.random = random
		}
	}
}

// WithExecutionConfig injects the host-level task backend policy. Submitted
// task definitions are resolved against it before persistence, so later
// configuration changes cannot alter unfinished workflows during recovery.
func WithExecutionConfig(cfg config.ExecutionConfig) Option {
	return func(e *Engine) {
		e.executionCfg = cfg
	}
}

// New 创建 Engine，并注入默认的内存版 repository 存储实现。
// 生产环境请优先使用 NewWithStore 注入 MySQL 实现。
func New(cfg config.OrchestratorConfig, logger *slog.Logger) *Engine {
	return NewWithStore(cfg, logger, repoinmemory.New())
}

// NewWithStore 使用显式注入的 repository 存储创建 Engine。
func NewWithStore(cfg config.OrchestratorConfig, logger *slog.Logger, stateStore repository.Store, options ...Option) *Engine {
	if logger == nil {
		logger = slog.Default()
	}

	lifecycleCtx, lifecycleCancel := context.WithCancel(context.Background())
	e := &Engine{
		stateStore:      stateStore,
		logger:          logger,
		cfg:             cfg,
		subscribers:     newSubscriberHub(),
		lifecycleCtx:    lifecycleCtx,
		lifecycleCancel: lifecycleCancel,
		accepting:       true,
		runs:            make(map[string]context.CancelFunc),
		shutdownDone:    make(chan struct{}),
		instanceID:      newEngineInstanceID(),
		now: func() time.Time {
			return time.Now().UTC()
		},
		random: func() float64 {
			return float64(time.Now().UnixNano()%1000000) / 1000000
		},
		activeAttempts: make(map[string]map[string]string),
		attemptLogs:    make(map[string]*attemptLogBudget),
	}

	globalTaskSlots, slotErr := orchestrator.NewTaskSlotLimiter(cfg.MaxConcurrentTasks)
	if slotErr != nil {
		// Config.Load rejects this condition. Keep New/NewWithStore defensive for
		// tests and embedders that construct OrchestratorConfig directly.
		globalTaskSlots, _ = orchestrator.NewTaskSlotLimiter(1)
		logger.Error("invalid global task-slot configuration; falling back to one slot", "error", slotErr)
	}
	e.globalTaskSlots = globalTaskSlots
	globalTaskSlots.SetObserver(func(snapshot orchestrator.TaskSlotSnapshot) {
		e.observeTaskSlots(snapshot)
	})
	perWorkflowSlots := cfg.MaxConcurrentTasksPerWorkflow
	if perWorkflowSlots == 0 {
		perWorkflowSlots = cfg.MaxConcurrentTasks
	}
	if perWorkflowSlots <= 0 {
		perWorkflowSlots = 1
	}

	// 构建调度器按任务调用的执行函数。每个任务创建独立执行器实例，
	// 避免共享可变执行状态，也让 Local/Docker 后端共享同一 attempt 门槛。
	execFn := func(ctx context.Context, task orchestrator.TaskDef, events chan<- types.ExecutionEvent) types.TaskResult {
		return e.executeTask(ctx, task, events)
	}

	e.scheduler = orchestrator.NewScheduler(
		perWorkflowSlots,
		cfg.WorkflowTimeout,
		cfg.TaskTimeout,
		execFn,
		logger,
	).WithGlobalTaskSlots(globalTaskSlots)
	for _, option := range options {
		if option != nil {
			option(e)
		}
	}

	// 构造期间同步完成恢复扫描，成功前 SubmitWorkflow 不会开始接收新请求。
	// 保持构造函数签名兼容：若恢复本身失败，后续提交会返回明确的 startupErr。
	if stateStore != nil {
		if err := e.Recover(context.Background()); err != nil {
			e.accepting = false
			e.startupErr = fmt.Errorf("engine: recovery scan: %w", err)
			logger.Error("engine recovery scan failed", "error", err)
		}
	}

	return e
}

// SetMetrics 为 Engine 注入可观测性指标。
// 传入 nil 表示禁用指标采集，不影响执行主流程。
func (e *Engine) SetMetrics(metrics *observability.EngineMetrics) {
	e.metrics = metrics
	if e.globalTaskSlots != nil {
		e.observeTaskSlots(e.globalTaskSlots.Snapshot())
	}
}

func (e *Engine) observeTaskSlots(snapshot orchestrator.TaskSlotSnapshot) {
	if e.metrics == nil {
		return
	}
	e.metrics.GlobalTaskSlotsCapacity.Set(int64(snapshot.Capacity))
	e.metrics.GlobalTaskSlotsInUse.Set(int64(snapshot.InUse))
	e.metrics.GlobalTaskSlotsWaiting.Set(int64(snapshot.Waiting))
}

// SubmitWorkflow 解析工作流 YAML，持久化初始工作流/任务记录，
// 并异步启动执行。返回生成的工作流 ID。
func (e *Engine) SubmitWorkflow(ctx context.Context, yamlData []byte) (string, error) {
	if e.stateStore == nil {
		return "", errStateStoreNotConfigured
	}

	// 关闭流程持有写锁后，新的提交会被明确拒绝；正常提交之间仍可并行。
	e.submitMu.RLock()
	defer e.submitMu.RUnlock()
	if !e.accepting {
		if e.startupErr != nil {
			return "", e.startupErr
		}
		return "", ErrShuttingDown
	}

	if len(yamlData) > maxWorkflowYAMLBytes {
		return "", fmt.Errorf("engine: workflow YAML exceeds size limit of %d bytes", maxWorkflowYAMLBytes)
	}

	dag, err := orchestrator.ParseWorkflow(yamlData)
	if err != nil {
		return "", fmt.Errorf("engine: %w", err)
	}
	if err := e.resolveTaskExecution(dag); err != nil {
		return "", err
	}
	if err := e.validateWorkflowRetryBudget(dag); err != nil {
		return "", err
	}

	id := e.nextWorkflowID()
	now := e.nowUTC()
	deadline := now.Add(e.cfg.WorkflowTimeout)

	// 初始事务尚未启动任何任务、不会产生外部副作用，因此仅在这一阶段
	// 可以安全重试仓储版本冲突。同一请求始终复用同一个 workflow ID。
	err = e.persistInitialWorkflow(ctx, id, yamlData, dag, now, deadline)
	if err != nil {
		return "", fmt.Errorf("engine: persist initial workflow state: %w", err)
	}

	// 工作流必须先被持久化为 RUNNING，才允许 Scheduler/Executor 启动任何任务。
	// 若该门槛失败，尽力写入 FAILED 并把错误返回给提交方；绝不启动脚本。
	if err := e.transitionWorkflowStatusWithRetry(id, types.WorkflowRunning, ""); err != nil {
		startErr := fmt.Errorf("engine: persist workflow running state: %w", err)
		if failErr := e.transitionWorkflowStatusWithRetry(id, types.WorkflowFailed, startErr.Error()); failErr != nil {
			e.logger.Error("failed to persist workflow start failure", "workflow_id", id, "error", failErr)
		}
		return id, startErr
	}

	workflowCtx, workflowCancel := context.WithCancel(e.lifecycleCtx)
	e.runsMu.Lock()
	e.runs[id] = workflowCancel
	e.runWG.Add(1)
	e.runsMu.Unlock()

	if e.metrics != nil {
		e.metrics.WorkflowsSubmitted.Inc()
		e.metrics.ActiveWorkflows.Inc()
	}

	e.subscribers.openWorkflow(id)
	e.logger.Info("workflow submitted", "workflow_id", id)

	// 在后台执行前，工作流已经具备可查询的 RUNNING 状态，并已登记到
	// Engine 生命周期中，shutdown 可取消并等待它收敛。
	go func() {
		plans := e.runWorkflow(workflowCtx, id, dag)
		e.finishRun(id)
		e.scheduleRetryPlans(plans)
	}()

	return id, nil
}

func (e *Engine) validateWorkflowRetryBudget(dag *orchestrator.DAG) error {
	if e.cfg.WorkflowTimeout <= 0 {
		return errors.New("engine: workflow timeout must be positive")
	}
	for _, node := range dag.Nodes {
		policy := node.Task.Retry
		if policy != nil && policy.MaxAttempts > 1 && policy.InitialBackoff >= e.cfg.WorkflowTimeout {
			return fmt.Errorf("engine: task %q retry initial_backoff exceeds workflow timeout", node.Task.ID)
		}
	}
	return nil
}

func (e *Engine) resolveTaskExecution(dag *orchestrator.DAG) error {
	if dag == nil {
		return errors.New("engine: workflow DAG is required")
	}
	defaultExecutor := e.executionCfg.DefaultExecutor
	if defaultExecutor == "" {
		defaultExecutor = types.TaskExecutorLocal
	}
	if defaultExecutor != types.TaskExecutorLocal && defaultExecutor != types.TaskExecutorDocker {
		return fmt.Errorf("engine: unsupported default executor %q", defaultExecutor)
	}
	for _, node := range dag.Nodes {
		task := &node.Task
		if task.Executor == "" {
			task.Executor = defaultExecutor
		}
		switch task.Executor {
		case types.TaskExecutorLocal:
			if task.Image != "" {
				return fmt.Errorf("engine: task %q image requires Docker executor", task.ID)
			}
		case types.TaskExecutorDocker:
			if task.Image == "" {
				task.Image = e.executionCfg.Docker.DefaultImage
			}
			if !executor.ValidateDockerImage(task.Image) {
				return fmt.Errorf("engine: task %q requires a valid Docker image", task.ID)
			}
		default:
			return fmt.Errorf("engine: task %q has unsupported executor %q", task.ID, task.Executor)
		}
	}
	return nil
}

func (e *Engine) executeTask(ctx context.Context, task orchestrator.TaskDef, events chan<- types.ExecutionEvent) types.TaskResult {
	switch task.Executor {
	case types.TaskExecutorDocker:
		x := executor.NewDocker(task.ID, executor.DockerConfig{
			Binary:                 dockerBinary(e.executionCfg.Docker.Binary),
			DefaultImage:           e.executionCfg.Docker.DefaultImage,
			Network:                dockerNetwork(e.executionCfg.Docker.Network),
			MemoryLimit:            e.executionCfg.Docker.MemoryLimit,
			CPULimit:               e.executionCfg.Docker.CPULimit,
			PidsLimit:              e.executionCfg.Docker.PidsLimit,
			WorkspaceHostPath:      e.executionCfg.Docker.WorkspaceHostPath,
			WorkspaceMountPath:     dockerWorkspaceMountPath(e.executionCfg.Docker.WorkspaceMountPath),
			WorkspaceReadOnly:      e.executionCfg.Docker.WorkspaceReadOnly,
			ReadOnlyRootFS:         e.executionCfg.Docker.ReadOnlyRootFS,
			TmpfsSize:              e.executionCfg.Docker.TmpfsSize,
			MaxCapturedOutputBytes: e.maxCapturedOutputBytes(),
		}, e.logger)
		return x.Execute(ctx, task, events)
	case types.TaskExecutorLocal:
		fallthrough
	default:
		x := executor.NewWithOptions(task.ID, e.logger, executor.Options{MaxCapturedOutputBytes: e.maxCapturedOutputBytes()})
		return x.Execute(ctx, task, events)
	}
}

func (e *Engine) maxCapturedOutputBytes() int {
	if e.executionCfg.MaxCapturedOutputBytes > 0 {
		return e.executionCfg.MaxCapturedOutputBytes
	}
	return executor.DefaultMaxCapturedOutputBytes
}

func (e *Engine) maxLogBytesPerAttempt() int {
	if e.executionCfg.MaxLogBytesPerAttempt > 0 {
		return e.executionCfg.MaxLogBytesPerAttempt
	}
	return defaultMaxLogBytesPerAttempt
}

func dockerBinary(value string) string {
	if value == "" {
		return "docker"
	}
	return value
}

func dockerNetwork(value string) string {
	if value == "" {
		return "none"
	}
	return value
}

func dockerWorkspaceMountPath(value string) string {
	if value == "" {
		return "/workspace"
	}
	return value
}

// Shutdown 停止接收新工作流，取消并等待当前运行中的工作流。
// ctx 决定调用方最多等待多久；重复调用共享同一次关闭过程，具备幂等性。
func (e *Engine) Shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	e.shutdownOnce.Do(func() {
		// 先取得提交写锁，确保此后的 SubmitWorkflow 无法通过接收门槛，
		// 同时等待已被接受的提交完成运行登记，避免 WaitGroup 的 Add/Wait 竞态。
		e.submitMu.Lock()
		e.accepting = false
		e.lifecycleCancel()

		e.runsMu.Lock()
		for _, cancel := range e.runs {
			cancel()
		}
		e.runsMu.Unlock()
		e.submitMu.Unlock()

		go func() {
			e.runWG.Wait()
			close(e.shutdownDone)
		}()
	})

	select {
	case <-e.shutdownDone:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// CancelWorkflow 是显式用户取消入口。它与 Shutdown 不同：正常服务关闭保留
// RETRY_WAIT 以便下次启动继续，而用户取消会清除等待计划并将未启动任务收敛。
func (e *Engine) CancelWorkflow(ctx context.Context, workflowID string) error {
	if e.stateStore == nil {
		return errStateStoreNotConfigured
	}
	if ctx == nil {
		ctx = context.Background()
	}
	workflow, err := e.stateStore.GetWorkflow(ctx, workflowID)
	if err != nil {
		return err
	}
	if isTerminalWorkflowStatus(workflow.Status) {
		return nil
	}
	if err := e.transitionWorkflowStatusWithRetry(workflowID, types.WorkflowCancelled, "workflow cancelled by user"); err != nil {
		return err
	}
	e.runsMu.Lock()
	if cancel := e.runs[workflowID]; cancel != nil {
		cancel()
	}
	e.runsMu.Unlock()
	tasks, err := e.stateStore.GetWorkflowTasks(ctx, workflowID)
	if err != nil {
		return err
	}
	now := e.nowUTC()
	for _, task := range tasks {
		if task.Status != types.TaskRetryWait && task.Status != types.TaskIdle {
			continue
		}
		if _, err := e.stateStore.TransitionTaskStatus(ctx, repository.TaskStatusTransition{
			WorkflowID: workflowID, TaskID: task.TaskID, ExpectedVersion: task.Version,
			ToStatus: types.TaskCancelled, CurrentStep: "cancelled", Error: "workflow cancelled by user",
			FinishedAt: &now, UpdatedAt: now,
		}); err != nil && !errors.Is(err, repository.ErrVersionConflict) {
			return err
		}
	}
	return nil
}

// GetWorkflowSnapshot 返回最新持久化的工作流及任务快照。
func (e *Engine) GetWorkflowSnapshot(ctx context.Context, workflowID string) (repository.WorkflowSnapshot, error) {
	if e.stateStore == nil {
		return repository.WorkflowSnapshot{}, errStateStoreNotConfigured
	}
	if workflowID == "" {
		return repository.WorkflowSnapshot{}, errors.New("engine: workflow id is required")
	}

	snapshot, err := e.stateStore.GetWorkflowSnapshot(ctx, workflowID)
	if err != nil {
		return repository.WorkflowSnapshot{}, fmt.Errorf("engine: get workflow snapshot %q: %w", workflowID, err)
	}
	return snapshot, nil
}

// GetWorkflowDefinition returns the immutable submission snapshot used for
// recovery and for exposing the retry policy of an already submitted workflow.
func (e *Engine) GetWorkflowDefinition(ctx context.Context, workflowID string) (repository.WorkflowDefinition, error) {
	if e.stateStore == nil {
		return repository.WorkflowDefinition{}, errStateStoreNotConfigured
	}
	if workflowID == "" {
		return repository.WorkflowDefinition{}, errors.New("engine: workflow id is required")
	}
	definition, err := e.stateStore.GetWorkflowDefinition(ctx, workflowID)
	if err != nil {
		return repository.WorkflowDefinition{}, fmt.Errorf("engine: get workflow definition %q: %w", workflowID, err)
	}
	return definition, nil
}

// ListTaskAttempts 返回任务的完整执行历史，而非 workflow_tasks 中的最新快照。
func (e *Engine) ListTaskAttempts(ctx context.Context, workflowID, taskID string) ([]repository.TaskAttempt, error) {
	if e.stateStore == nil {
		return nil, errStateStoreNotConfigured
	}
	if workflowID == "" || taskID == "" {
		return nil, errors.New("engine: workflow id and task id are required")
	}
	attempts, err := e.stateStore.ListTaskAttempts(ctx, workflowID, taskID)
	if err != nil {
		return nil, fmt.Errorf("engine: list task attempts %q/%q: %w", workflowID, taskID, err)
	}
	return attempts, nil
}

// ListTaskAttemptLogs 返回单次 attempt 的日志；stdout/stderr 继续通过 Step 区分。
func (e *Engine) ListTaskAttemptLogs(ctx context.Context, attemptID string, limit int) ([]repository.TaskLog, error) {
	if e.stateStore == nil {
		return nil, errStateStoreNotConfigured
	}
	if attemptID == "" {
		return nil, errors.New("engine: attempt id is required")
	}
	logs, err := e.stateStore.ListTaskAttemptLogs(ctx, attemptID, limit)
	if err != nil {
		return nil, fmt.Errorf("engine: list task attempt logs %q: %w", attemptID, err)
	}
	return logs, nil
}

// ListWorkflows 返回最近的工作流列表（按提交时间倒序）。
func (e *Engine) ListWorkflows(ctx context.Context, limit int) ([]repository.Workflow, error) {
	if e.stateStore == nil {
		return nil, errStateStoreNotConfigured
	}
	if limit <= 0 {
		limit = 20
	}

	workflows, err := e.stateStore.ListWorkflows(ctx, limit)
	if err != nil {
		return nil, fmt.Errorf("engine: list workflows: %w", err)
	}
	return workflows, nil
}

// GetStatus 基于持久化快照组装并返回工作流状态视图。
func (e *Engine) GetStatus(workflowID string) (WorkflowState, error) {
	snapshot, err := e.GetWorkflowSnapshot(context.Background(), workflowID)
	if err != nil {
		return WorkflowState{}, err
	}

	results := make([]types.TaskResult, 0, len(snapshot.Tasks))
	for _, task := range snapshot.Tasks {
		results = append(results, taskSnapshotToResult(task))
	}

	return WorkflowState{
		ID:      snapshot.Workflow.WorkflowID,
		Status:  snapshot.Workflow.Status,
		Results: results,
		Error:   snapshot.Workflow.Error,
	}, nil
}

// Subscribe 为指定工作流创建并返回事件订阅通道。
// 若工作流已处于终态，则返回一个已关闭通道。
func (e *Engine) Subscribe(workflowID string) (<-chan types.ExecutionEvent, func(), error) {
	if e.stateStore == nil {
		return nil, nil, errStateStoreNotConfigured
	}

	workflow, err := e.stateStore.GetWorkflow(context.Background(), workflowID)
	if err != nil {
		return nil, nil, fmt.Errorf("engine: subscribe workflow %q: %w", workflowID, err)
	}

	ch := make(chan types.ExecutionEvent, 64)
	if isTerminalWorkflowStatus(workflow.Status) {
		close(ch)
		return ch, func() {}, nil
	}

	e.subscribers.add(workflowID, ch)
	cancel := func() {
		e.subscribers.remove(workflowID, ch)
	}
	return ch, cancel, nil
}

// runWorkflow 驱动一个可执行片段。重试等待会保留工作流 RUNNING 和订阅者，
// 并返回数据库已持久化的计划；只有终态才关闭订阅和 ActiveWorkflows 指标。
func (e *Engine) runWorkflow(ctx context.Context, workflowID string, dag *orchestrator.DAG) []retryPlan {
	terminal := true
	defer e.clearAttemptLogBudgets(workflowID)
	defer func() {
		if terminal {
			e.subscribers.closeWorkflow(workflowID)
		}
	}()
	runStart := time.Now()
	defer func() {
		if e.metrics == nil || !terminal {
			return
		}
		e.metrics.ActiveWorkflows.Add(-1)
		e.metrics.WorkflowDuration.ObserveDuration(runStart)
	}()

	events := make(chan types.ExecutionEvent, e.cfg.SchedulerBufferSize)
	fanoutDone := make(chan struct{})
	go func() {
		defer close(fanoutDone)
		for ev := range events {
			e.subscribers.broadcast(workflowID, ev)
			if err := e.persistExecutionEvent(workflowID, ev); err != nil {
				e.logger.Error("failed to persist execution event", "workflow_id", workflowID, "task_id", ev.TaskID, "step", ev.Step, "error", err)
			}
		}
	}()

	workflow, err := e.stateStore.GetWorkflow(context.Background(), workflowID)
	if err != nil {
		close(events)
		<-fanoutDone
		e.logger.Error("failed to load workflow before scheduling", "workflow_id", workflowID, "error", err)
		return nil
	}
	var plans []retryPlan
	var plansMu sync.Mutex
	scheduler := e.scheduler.WithWorkflowID(workflowID).WithBeforeExecute(func(taskCtx context.Context, task orchestrator.TaskDef) error {
		return e.prepareTaskAttempt(taskCtx, workflowID, task.ID)
	}).WithBeforeLaunch(func(taskCtx context.Context, task *orchestrator.TaskDef) error {
		if err := e.startTaskAttempt(taskCtx, workflowID, task.ID); err != nil {
			return err
		}
		attemptID, ok := e.activeAttemptID(workflowID, task.ID)
		if !ok {
			return fmt.Errorf("engine: missing active attempt after launch gate for %s/%s", workflowID, task.ID)
		}
		task.WorkflowID = workflowID
		task.AttemptID = attemptID
		return nil
	}).WithAfterExecute(func(taskCtx context.Context, task orchestrator.TaskDef, result types.TaskResult) (orchestrator.TaskResultAction, error) {
		action, plan, persistErr := e.persistTaskResultWithRetry(workflowID, task, result, workflow.DeadlineAt)
		if persistErr != nil {
			return orchestrator.TaskResultFailure, persistErr
		}
		e.forgetActiveAttempt(workflowID, result.TaskID)
		if e.metrics != nil {
			status := "error"
			if result.Success {
				status = "success"
			}
			e.metrics.TasksExecuted.Inc("status", status)
			e.metrics.TaskDuration.Observe(result.Duration.Seconds(), "status", status)
		}
		if plan != nil {
			plansMu.Lock()
			plans = append(plans, *plan)
			plansMu.Unlock()
		}
		return action, nil
	})
	if workflow.DeadlineAt != nil {
		scheduler = scheduler.WithWorkflowDeadline(*workflow.DeadlineAt, e.nowUTC)
	}
	results, runErr := scheduler.Run(ctx, dag, events)
	close(events)
	<-fanoutDone

	if errors.Is(runErr, orchestrator.ErrRetryWaiting) {
		terminal = false
		e.logger.Info("workflow waiting for task retry", "workflow_id", workflowID, "tasks", len(plans))
		return plans
	}
	if runErr != nil {
		terminalStatus := types.WorkflowFailed
		if errors.Is(runErr, context.Canceled) || errors.Is(ctx.Err(), context.Canceled) {
			terminalStatus = types.WorkflowCancelled
		}
		if e.metrics != nil {
			e.metrics.WorkflowsCompleted.Inc("status", string(terminalStatus))
		}
		e.logger.Error("workflow ended unsuccessfully", "workflow_id", workflowID, "status", terminalStatus, "error", runErr)
		if err := e.transitionWorkflowStatusWithRetry(workflowID, terminalStatus, runErr.Error()); err != nil {
			e.logger.Error("failed to persist workflow terminal state", "workflow_id", workflowID, "status", terminalStatus, "error", err)
		}
		if err := e.settleRetryWaits(workflowID, terminalStatus, "workflow ended before scheduled retry: "+runErr.Error()); err != nil {
			e.logger.Error("failed to settle retry waits for terminal workflow", "workflow_id", workflowID, "error", err)
		}
		return nil
	}
	if e.metrics != nil {
		e.metrics.WorkflowsCompleted.Inc("status", string(types.WorkflowCompleted))
	}
	if err := e.transitionWorkflowStatusWithRetry(workflowID, types.WorkflowCompleted, ""); err != nil {
		terminalErr := fmt.Errorf("persist workflow completed state: %w", err)
		e.logger.Error("failed to persist workflow completed state", "workflow_id", workflowID, "error", err)
		if failErr := e.transitionWorkflowStatusWithRetry(workflowID, types.WorkflowFailed, terminalErr.Error()); failErr != nil {
			e.logger.Error("failed to persist workflow completion persistence failure", "workflow_id", workflowID, "error", failErr)
		}
		return nil
	}
	e.logger.Info("workflow completed", "workflow_id", workflowID, "tasks", len(results))
	return nil
}

func (e *Engine) transitionWorkflowStatusWithRetry(workflowID string, to types.WorkflowStatus, errMsg string) error {
	if e.stateStore == nil {
		return errStateStoreNotConfigured
	}

	// 基于版本号做乐观锁重试，解决并发状态更新冲突。
	for i := 0; i < stateTransitionMaxAttempts; i++ {
		current, err := e.stateStore.GetWorkflow(context.Background(), workflowID)
		if err != nil {
			return err
		}
		if current.Status == to {
			return nil
		}

		now := time.Now().UTC()
		transition := repository.WorkflowStatusTransition{
			WorkflowID:      workflowID,
			ExpectedVersion: current.Version,
			ToStatus:        to,
			Error:           errMsg,
			UpdatedAt:       now,
		}

		// 仅在首次进入 RUNNING 时写 started_at，避免并发重试污染时间语义。
		if to == types.WorkflowRunning && current.StartedAt == nil {
			transition.StartedAt = &now
		}
		if isTerminalWorkflowStatus(to) {
			transition.FinishedAt = &now
		}

		if _, err := e.stateStore.TransitionWorkflowStatus(context.Background(), transition); err != nil {
			if errors.Is(err, repository.ErrVersionConflict) {
				time.Sleep(retryBackoff(i))
				continue
			}
			return err
		}
		return nil
	}

	return repository.ErrVersionConflict
}

// persistInitialWorkflow 创建工作流与全部任务初始快照。内存仓储以全局 revision
// 检测事务冲突，其他工作流的正常写入也会触发冲突；这里在无副作用阶段有限重试。
func (e *Engine) persistInitialWorkflow(ctx context.Context, workflowID string, sourceYAML []byte, dag *orchestrator.DAG, now time.Time, deadlines ...time.Time) error {
	deadline := now.Add(e.cfg.WorkflowTimeout)
	if len(deadlines) > 0 {
		deadline = deadlines[0]
	}
	definition, err := workflowDefinitionFromDAG(workflowID, sourceYAML, dag, now)
	if err != nil {
		return err
	}
	for attempt := 0; attempt < initialPersistMaxAttempts; attempt++ {
		err := e.stateStore.RunInTx(ctx, func(txCtx context.Context, tx repository.TxStore) error {
			if err := tx.SaveWorkflow(txCtx, repository.Workflow{
				WorkflowID:  workflowID,
				Status:      types.WorkflowPending,
				Version:     1,
				SubmittedAt: now,
				DeadlineAt:  &deadline,
				CreatedAt:   now,
				UpdatedAt:   now,
			}); err != nil {
				return err
			}
			if err := tx.SaveWorkflowDefinition(txCtx, definition); err != nil {
				return err
			}

			tasks := make([]orchestrator.TaskDef, 0, len(dag.Nodes))
			for _, node := range dag.Nodes {
				tasks = append(tasks, node.Task)
			}
			sort.Slice(tasks, func(i, j int) bool { return tasks[i].ID < tasks[j].ID })

			for _, task := range tasks {
				if err := tx.UpsertTask(txCtx, repository.WorkflowTask{
					WorkflowID:  workflowID,
					TaskID:      task.ID,
					Status:      types.TaskIdle,
					CurrentStep: "queued",
					Version:     1,
					CreatedAt:   now,
					UpdatedAt:   now,
				}); err != nil {
					return err
				}
			}
			return nil
		})
		if !errors.Is(err, repository.ErrVersionConflict) {
			return err
		}
		if attempt == initialPersistMaxAttempts-1 {
			return err
		}
		if err := waitForRetry(ctx, initialRetryBackoff(attempt, workflowID)); err != nil {
			return err
		}
	}
	return repository.ErrVersionConflict
}

// prepareTaskAttempt 原子创建 PREPARED attempt 并将任务汇总状态写为 RUNNING。
// 此时还没有进程，版本冲突只能重试状态写入，绝不重试脚本本身。
func (e *Engine) prepareTaskAttempt(ctx context.Context, workflowID, taskID string) error {
	for retry := 0; retry < initialPersistMaxAttempts; retry++ {
		current, err := e.getWorkflowTask(ctx, workflowID, taskID)
		if err != nil {
			return err
		}
		if current.Status != types.TaskIdle && current.Status != types.TaskRetryWait {
			return fmt.Errorf("engine: task %s/%s is %s, cannot create attempt", workflowID, taskID, current.Status)
		}
		now := e.nowUTC()
		if current.Status == types.TaskRetryWait {
			if current.NextRunAt == nil || current.NextRunAt.After(now) {
				return fmt.Errorf("engine: task %s/%s retry is not due", workflowID, taskID)
			}
			if current.NextAttemptNumber == 0 {
				return fmt.Errorf("engine: task %s/%s retry plan has no next attempt number", workflowID, taskID)
			}
		}

		existing, err := e.stateStore.ListTaskAttempts(ctx, workflowID, taskID)
		if err != nil {
			return err
		}
		for _, attempt := range existing {
			if !repository.IsTerminalTaskAttemptStatus(attempt.Status) {
				return repository.ErrActiveTaskAttempt
			}
		}

		attemptNumber := uint32(len(existing) + 1)
		if current.Status == types.TaskRetryWait {
			attemptNumber = current.NextAttemptNumber
		}
		attempt := repository.TaskAttempt{
			AttemptID:        e.nextAttemptID(),
			WorkflowID:       workflowID,
			TaskID:           taskID,
			AttemptNumber:    attemptNumber,
			Status:           types.TaskAttemptPrepared,
			EngineInstanceID: e.instanceID,
			CreatedAt:        now,
			UpdatedAt:        now,
		}
		err = e.stateStore.RunInTx(ctx, func(txCtx context.Context, tx repository.TxStore) error {
			if err := tx.CreateTaskAttempt(txCtx, attempt); err != nil {
				return err
			}
			_, err := tx.TransitionTaskStatus(txCtx, repository.TaskStatusTransition{
				WorkflowID:      workflowID,
				TaskID:          taskID,
				ExpectedVersion: current.Version,
				ToStatus:        types.TaskRunning,
				CurrentStep:     "attempt-prepared",
				StartedAt:       &now,
				UpdatedAt:       now,
			})
			return err
		})
		if err == nil {
			e.rememberActiveAttempt(workflowID, taskID, attempt.AttemptID)
			return nil
		}
		if !errors.Is(err, repository.ErrVersionConflict) {
			return err
		}
		if retry == initialPersistMaxAttempts-1 {
			return err
		}
		if err := waitForRetry(ctx, initialRetryBackoff(retry, workflowID+":"+taskID)); err != nil {
			return err
		}
	}
	return repository.ErrVersionConflict
}

// startTaskAttempt 是 exec.Start 前的最后一条持久化门槛。PREPARED 留在
// 崩溃后表示执行器从未获准启动；RUNNING 则表示启动结果可能已丢失，恢复时必须
// 进入 LOST，不能自动重跑。实际进程成功启动时间由执行器结果回填；RUNNING 且
// StartedAt 为空时明确表示“启动是否完成未知”。
func (e *Engine) startTaskAttempt(ctx context.Context, workflowID, taskID string) error {
	attemptID, ok := e.activeAttemptID(workflowID, taskID)
	if !ok {
		return fmt.Errorf("engine: no prepared attempt for task %s/%s", workflowID, taskID)
	}
	for retry := 0; retry < stateTransitionMaxAttempts; retry++ {
		attempt, err := e.stateStore.GetTaskAttempt(ctx, attemptID)
		if err != nil {
			return err
		}
		if attempt.Status == types.TaskAttemptRunning {
			return nil
		}
		if attempt.Status != types.TaskAttemptPrepared {
			return fmt.Errorf("engine: attempt %s is %s, cannot launch", attemptID, attempt.Status)
		}
		now := time.Now().UTC()
		_, err = e.stateStore.TransitionTaskAttempt(ctx, repository.TaskAttemptTransition{
			AttemptID:                attemptID,
			ExpectedVersion:          attempt.Version,
			ExpectedEngineInstanceID: e.instanceID,
			ToStatus:                 types.TaskAttemptRunning,
			UpdatedAt:                now,
		})
		if err == nil {
			return nil
		}
		if !errors.Is(err, repository.ErrVersionConflict) {
			return err
		}
		if retry == stateTransitionMaxAttempts-1 {
			return err
		}
		if err := waitForRetry(ctx, retryBackoff(retry)); err != nil {
			return err
		}
	}
	return repository.ErrVersionConflict
}

func (e *Engine) finishRun(workflowID string) {
	e.runsMu.Lock()
	delete(e.runs, workflowID)
	e.runsMu.Unlock()
	e.runWG.Done()
}

// scheduleRetryPlans uses timers only as a wake-up optimization. The task
// snapshot's RETRY_WAIT + next_run_at remains the durable source of truth.
func (e *Engine) scheduleRetryPlans(plans []retryPlan) {
	for _, plan := range plans {
		if plan.workflowID == "" || plan.taskID == "" || plan.nextRunAt.IsZero() {
			continue
		}
		plan := plan
		go func() {
			delay := plan.nextRunAt.Sub(e.nowUTC())
			if delay < 0 {
				delay = 0
			}
			timer := time.NewTimer(delay)
			defer timer.Stop()
			select {
			case <-e.lifecycleCtx.Done():
				return
			case <-timer.C:
				e.launchRetryWorkflow(plan.workflowID, plan.taskID)
			}
		}()
	}
}

// launchRetryWorkflow re-reads durable state after every wake-up. Duplicate
// timers and restart recovery can therefore race harmlessly: only RETRY_WAIT
// tasks that are due can pass prepareTaskAttempt's transaction gate.
func (e *Engine) launchRetryWorkflow(workflowID, taskID string) {
	if e.lifecycleCtx.Err() != nil {
		return
	}
	workflow, err := e.stateStore.GetWorkflow(context.Background(), workflowID)
	if err != nil || workflow.Status != types.WorkflowRunning {
		return
	}
	if workflow.DeadlineAt != nil && !workflow.DeadlineAt.After(e.nowUTC()) {
		_ = e.failExpiredRetryWait(workflowID, taskID, "workflow deadline elapsed before retry")
		return
	}
	task, err := e.getWorkflowTask(context.Background(), workflowID, taskID)
	if err != nil || task.Status != types.TaskRetryWait || task.NextRunAt == nil {
		return
	}
	if task.NextRunAt.After(e.nowUTC()) {
		e.scheduleRetryPlans([]retryPlan{{workflowID: workflowID, taskID: taskID, nextRunAt: *task.NextRunAt}})
		return
	}
	definition, err := e.stateStore.GetWorkflowDefinition(context.Background(), workflowID)
	if err != nil {
		_ = e.failExpiredRetryWait(workflowID, taskID, "retry definition snapshot unavailable: "+err.Error())
		return
	}
	dag, err := dagFromDefinition(definition)
	if err != nil {
		_ = e.failExpiredRetryWait(workflowID, taskID, "retry definition snapshot invalid: "+err.Error())
		return
	}
	tasks, err := e.stateStore.GetWorkflowTasks(context.Background(), workflowID)
	if err != nil {
		return
	}
	completed := make(map[string]bool)
	for _, snapshot := range tasks {
		if snapshot.Status == types.TaskFinished {
			completed[snapshot.TaskID] = true
		}
	}
	if err := markCompletedNodes(dag, completed); err != nil {
		_ = e.failExpiredRetryWait(workflowID, taskID, "retry dependency snapshot invalid: "+err.Error())
		return
	}
	e.startWorkflowRun(workflowID, dag)
}

func (e *Engine) startWorkflowRun(workflowID string, dag *orchestrator.DAG) {
	// 与 SubmitWorkflow 共用关闭门槛：Shutdown 持有写锁后，延迟 timer 或恢复
	// 扫描不能再向 WaitGroup Add，避免 Add/Wait 竞态和关闭期间的新进程启动。
	e.submitMu.RLock()
	defer e.submitMu.RUnlock()
	if !e.accepting {
		return
	}
	if e.lifecycleCtx.Err() != nil {
		return
	}
	workflowCtx, workflowCancel := context.WithCancel(e.lifecycleCtx)
	e.runsMu.Lock()
	if _, exists := e.runs[workflowID]; exists {
		e.runsMu.Unlock()
		workflowCancel()
		return
	}
	e.runs[workflowID] = workflowCancel
	e.runWG.Add(1)
	e.runsMu.Unlock()
	e.subscribers.openWorkflow(workflowID)
	go func() {
		plans := e.runWorkflow(workflowCtx, workflowID, dag)
		e.finishRun(workflowID)
		e.scheduleRetryPlans(plans)
	}()
}

func (e *Engine) failExpiredRetryWait(workflowID, taskID, reason string) error {
	task, err := e.getWorkflowTask(context.Background(), workflowID, taskID)
	if err != nil || task.Status != types.TaskRetryWait {
		return err
	}
	now := e.nowUTC()
	if _, err := e.stateStore.TransitionTaskStatus(context.Background(), repository.TaskStatusTransition{
		WorkflowID: workflowID, TaskID: taskID, ExpectedVersion: task.Version,
		ToStatus: types.TaskErrored, CurrentStep: "retry-deadline-elapsed", Error: reason,
		FinishedAt: &now, UpdatedAt: now,
	}); err != nil {
		return err
	}
	return e.transitionWorkflowStatusWithRetry(workflowID, types.WorkflowFailed, reason)
}

// settleRetryWaits prevents a terminal workflow from retaining executable
// waiting plans. It is deliberately not used by normal Shutdown, where plans
// must survive for the next Engine instance.
func (e *Engine) settleRetryWaits(workflowID string, workflowStatus types.WorkflowStatus, reason string) error {
	tasks, err := e.stateStore.GetWorkflowTasks(context.Background(), workflowID)
	if err != nil {
		return err
	}
	target := types.TaskErrored
	if workflowStatus == types.WorkflowCancelled {
		target = types.TaskCancelled
	}
	now := e.nowUTC()
	for _, task := range tasks {
		if task.Status != types.TaskRetryWait {
			continue
		}
		if _, err := e.stateStore.TransitionTaskStatus(context.Background(), repository.TaskStatusTransition{
			WorkflowID: workflowID, TaskID: task.TaskID, ExpectedVersion: task.Version,
			ToStatus: target, CurrentStep: "retry-blocked", Error: reason, FinishedAt: &now, UpdatedAt: now,
		}); err != nil && !errors.Is(err, repository.ErrVersionConflict) {
			return err
		}
	}
	return nil
}

// nextWorkflowID 保持现有 wf-<decimal> 格式，同时避免多个 goroutine 在同一
// Unix 纳秒内生成相同 ID。单次提交的持久化重试仍复用该 ID。
func (e *Engine) nextWorkflowID() string {
	for {
		now := time.Now().UnixNano()
		last := e.lastWorkflowID.Load()
		candidate := now
		if candidate <= last {
			candidate = last + 1
		}
		if e.lastWorkflowID.CompareAndSwap(last, candidate) {
			return fmt.Sprintf("wf-%d", candidate)
		}
	}
}

func (e *Engine) nextAttemptID() string {
	for {
		now := time.Now().UnixNano()
		last := e.lastAttemptID.Load()
		candidate := now
		if candidate <= last {
			candidate = last + 1
		}
		if e.lastAttemptID.CompareAndSwap(last, candidate) {
			return fmt.Sprintf("att-%s-%d", e.instanceID, candidate)
		}
	}
}

func newEngineInstanceID() string {
	buf := make([]byte, 12)
	if _, err := rand.Read(buf); err == nil {
		return "eng-" + hex.EncodeToString(buf)
	}
	// crypto/rand 极少失败；退化路径仍保持同一进程内唯一且只用于事实归属。
	return fmt.Sprintf("eng-fallback-%d", time.Now().UnixNano())
}

// InstanceID 返回本次服务启动的 Engine 身份。它仅用于识别重启前遗留的
// attempt，不是多实例租约或分布式 claim。
func (e *Engine) InstanceID() string {
	return e.instanceID
}

func (e *Engine) getWorkflowTask(ctx context.Context, workflowID, taskID string) (repository.WorkflowTask, error) {
	tasks, err := e.stateStore.GetWorkflowTasks(ctx, workflowID)
	if err != nil {
		return repository.WorkflowTask{}, err
	}
	for _, task := range tasks {
		if task.TaskID == taskID {
			return task, nil
		}
	}
	return repository.WorkflowTask{}, repository.ErrTaskNotFound
}

func (e *Engine) rememberActiveAttempt(workflowID, taskID, attemptID string) {
	e.attemptsMu.Lock()
	byTask := e.activeAttempts[workflowID]
	if byTask == nil {
		byTask = make(map[string]string)
		e.activeAttempts[workflowID] = byTask
	}
	byTask[taskID] = attemptID
	e.attemptsMu.Unlock()

	e.logsMu.Lock()
	if _, exists := e.attemptLogs[attemptID]; !exists {
		e.attemptLogs[attemptID] = &attemptLogBudget{workflowID: workflowID}
	}
	e.logsMu.Unlock()
}

func (e *Engine) activeAttemptID(workflowID, taskID string) (string, bool) {
	e.attemptsMu.RLock()
	defer e.attemptsMu.RUnlock()
	attemptID, ok := e.activeAttempts[workflowID][taskID]
	return attemptID, ok
}

func (e *Engine) forgetActiveAttempt(workflowID, taskID string) {
	e.attemptsMu.Lock()
	defer e.attemptsMu.Unlock()
	byTask := e.activeAttempts[workflowID]
	if byTask == nil {
		return
	}
	delete(byTask, taskID)
	if len(byTask) == 0 {
		delete(e.activeAttempts, workflowID)
	}
}

// reserveAttemptLogBytes returns whether an event's content may be persisted.
// The one-time marker is deliberately small and is not charged against the
// limit, so operators can always tell that log history was truncated.
func (e *Engine) reserveAttemptLogBytes(workflowID, attemptID string, bytes int) (persist bool, marker bool) {
	if attemptID == "" {
		return true, false
	}
	e.logsMu.Lock()
	defer e.logsMu.Unlock()
	budget := e.attemptLogs[attemptID]
	if budget == nil {
		budget = &attemptLogBudget{workflowID: workflowID}
		e.attemptLogs[attemptID] = budget
	}
	if budget.truncated {
		return false, false
	}
	if bytes <= 0 || budget.usedBytes+bytes <= e.maxLogBytesPerAttempt() {
		budget.usedBytes += bytes
		return true, false
	}
	budget.truncated = true
	return false, true
}

func (e *Engine) clearAttemptLogBudgets(workflowID string) {
	e.logsMu.Lock()
	defer e.logsMu.Unlock()
	for attemptID, budget := range e.attemptLogs {
		if budget.workflowID == workflowID {
			delete(e.attemptLogs, attemptID)
		}
	}
}

func workflowDefinitionFromDAG(workflowID string, sourceYAML []byte, dag *orchestrator.DAG, createdAt time.Time) (repository.WorkflowDefinition, error) {
	if dag == nil || len(dag.Nodes) == 0 {
		return repository.WorkflowDefinition{}, errors.New("engine: empty DAG definition")
	}
	tasks := make([]orchestrator.TaskDef, 0, len(dag.Nodes))
	for _, node := range dag.Nodes {
		tasks = append(tasks, node.Task)
	}
	sort.Slice(tasks, func(i, j int) bool { return tasks[i].ID < tasks[j].ID })
	definition := repository.WorkflowDefinition{
		WorkflowID: workflowID,
		SourceYAML: append([]byte(nil), sourceYAML...),
		CreatedAt:  createdAt,
		Tasks:      make([]repository.WorkflowTaskDefinition, 0, len(tasks)),
	}
	for _, task := range tasks {
		dependsOn := append([]string(nil), task.DependsOn...)
		sort.Strings(dependsOn)
		var timeout *time.Duration
		if task.Timeout != nil {
			value := *task.Timeout
			timeout = &value
		}
		definition.Tasks = append(definition.Tasks, repository.WorkflowTaskDefinition{
			WorkflowID: workflowID,
			TaskID:     task.ID,
			Script:     task.Script,
			Timeout:    timeout,
			DependsOn:  dependsOn,
			Retry:      cloneRetryPolicy(task.Retry),
			Executor:   task.Executor,
			Image:      task.Image,
		})
	}
	definition.DefinitionHash = canonicalDefinitionHash(definition.SourceYAML, definition.Tasks)
	return definition, nil
}

// canonicalDefinitionHash covers both the original YAML and the normalized
// fields that actually execute. Source YAML alone cannot attest a resolved
// default executor or image after an Engine restart.
func canonicalDefinitionHash(sourceYAML []byte, tasks []repository.WorkflowTaskDefinition) string {
	payload, err := json.Marshal(struct {
		SourceYAML []byte                              `json:"source_yaml"`
		Tasks      []repository.WorkflowTaskDefinition `json:"tasks"`
	}{SourceYAML: sourceYAML, Tasks: tasks})
	if err != nil {
		// All definition fields are serializable Go values. Retain a deterministic
		// fallback rather than silently omitting execution metadata.
		payload = append([]byte(nil), sourceYAML...)
		for _, task := range tasks {
			payload = append(payload, 0)
			payload = append(payload, task.TaskID...)
			payload = append(payload, 0)
			payload = append(payload, string(task.Executor)...)
			payload = append(payload, 0)
			payload = append(payload, task.Image...)
		}
	}
	return fmt.Sprintf("%x", sha256.Sum256(payload))
}

func legacyDefinitionHash(sourceYAML []byte) string {
	return fmt.Sprintf("%x", sha256.Sum256(sourceYAML))
}

func cloneRetryPolicy(policy *types.RetryPolicy) *types.RetryPolicy {
	if policy == nil {
		return nil
	}
	cloned := *policy
	cloned.RetryOn = append([]types.TaskFailureKind(nil), policy.RetryOn...)
	cloned.RetryExitCodes = append([]int(nil), policy.RetryExitCodes...)
	return &cloned
}

func retryBackoff(attempt int) time.Duration {
	// 1ms, 2ms, 4ms ... capped at 32ms；提交阶段没有外部副作用。
	if attempt >= 5 {
		return 32 * time.Millisecond
	}
	delay := time.Millisecond << attempt
	return delay
}

func initialRetryBackoff(attempt int, workflowID string) time.Duration {
	// 为并发提交加入由 workflow ID 派生的稳定微小抖动，避免全部提交在
	// 同一 revision 上以相同步长反复碰撞；不依赖全局随机数，测试可复现。
	var hash uint64 = 1469598103934665603
	for i := 0; i < len(workflowID); i++ {
		hash ^= uint64(workflowID[i])
		hash *= 1099511628211
	}
	return retryBackoff(attempt) + time.Duration(hash%7)*time.Millisecond
}

func waitForRetry(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (e *Engine) persistExecutionEvent(workflowID string, ev types.ExecutionEvent) error {
	if e.stateStore == nil {
		return errStateStoreNotConfigured
	}
	if ev.TaskID == "" {
		return nil
	}

	eventAt := ev.Timestamp.UTC()
	if eventAt.IsZero() {
		eventAt = time.Now().UTC()
	}

	attemptID := ev.AttemptID
	if attemptID == "" {
		attemptID, _ = e.activeAttemptID(workflowID, ev.TaskID)
	}
	if persist, marker := e.reserveAttemptLogBytes(workflowID, attemptID, len(ev.Content)); !persist {
		if !marker {
			return nil
		}
		ev.Step = "log_truncated"
		ev.Content = fmt.Sprintf("execution log capture truncated after %d bytes", e.maxLogBytesPerAttempt())
	}
	return e.stateStore.AppendTaskLog(context.Background(), repository.TaskLog{
		WorkflowID: workflowID,
		TaskID:     ev.TaskID,
		AttemptID:  attemptID,
		Step:       ev.Step,
		Content:    ev.Content,
		ToolCall:   ev.ToolCall,
		OccurredAt: eventAt,
		CreatedAt:  eventAt,
	})
}

func (e *Engine) persistTaskResult(workflowID string, result types.TaskResult) error {
	_, _, err := e.persistTaskResultWithRetry(workflowID, orchestrator.TaskDef{ID: result.TaskID}, result, nil)
	return err
}

// persistTaskResultWithRetry first persists the immutable attempt outcome. A
// retryable failure is then atomically summarized as RETRY_WAIT on the task;
// the old attempt remains terminal forever. Any persistence error is treated
// as final, never as permission to retry a possibly side-effecting command.
func (e *Engine) persistTaskResultWithRetry(workflowID string, taskDef orchestrator.TaskDef, result types.TaskResult, deadline *time.Time) (orchestrator.TaskResultAction, *retryPlan, error) {
	if e.stateStore == nil {
		return orchestrator.TaskResultFailure, nil, errStateStoreNotConfigured
	}
	if result.TaskID == "" {
		return orchestrator.TaskResultFailure, nil, nil
	}

	attemptID, ok := e.activeAttemptID(workflowID, result.TaskID)
	if !ok {
		// PREPARED attempt 创建失败或调度器在获得执行槽前被取消时，进程从未
		// 启动，也不应伪造 attempt；仅让任务汇总状态解释这次工作流失败。
		err := e.persistTaskResultWithoutAttempt(workflowID, result)
		return orchestrator.TaskResultFailure, nil, err
	}

	for retry := 0; retry < initialPersistMaxAttempts; retry++ {
		attempt, err := e.stateStore.GetTaskAttempt(context.Background(), attemptID)
		if err != nil {
			return orchestrator.TaskResultFailure, nil, err
		}
		if repository.IsTerminalTaskAttemptStatus(attempt.Status) {
			return orchestrator.TaskResultFailure, nil, fmt.Errorf("engine: attempt %s is already terminal (%s)", attemptID, attempt.Status)
		}
		current, err := e.getWorkflowTask(context.Background(), workflowID, result.TaskID)
		if err != nil {
			return orchestrator.TaskResultFailure, nil, err
		}
		attemptStatus, _, _, failureKind := taskResultOutcome(result)
		plan, delay, shouldRetry, err := e.retryPlanFor(taskDef, attempt, result, deadline)
		if err != nil {
			return orchestrator.TaskResultFailure, nil, err
		}
		if shouldRetry {
			plan.workflowID = workflowID
			plan.taskID = result.TaskID
			now := e.nowUTC()
			err = e.stateStore.RunInTx(context.Background(), func(txCtx context.Context, tx repository.TxStore) error {
				if _, err := tx.TransitionTaskAttempt(txCtx, repository.TaskAttemptTransition{
					AttemptID: attemptID, ExpectedVersion: attempt.Version, ExpectedEngineInstanceID: e.instanceID,
					ToStatus: attemptStatus, FailureKind: failureKind, ErrorSummary: result.Error,
					Output: result.Output, ExitCode: result.ExitCode, ExitSignal: result.ExitSignal,
					StartedAt: result.StartedAt, FinishedAt: &now, UpdatedAt: now,
				}); err != nil {
					return err
				}
				_, err := tx.TransitionTaskStatus(txCtx, repository.TaskStatusTransition{
					WorkflowID: workflowID, TaskID: result.TaskID, ExpectedVersion: current.Version,
					ToStatus: types.TaskRetryWait, CurrentStep: "retry-wait", Output: result.Output,
					Error: result.Error, NextRunAt: &plan.nextRunAt, NextAttemptNumber: attempt.AttemptNumber + 1,
					RetryFailureKind: failureKind, RetryDelay: delay, UpdatedAt: now,
				})
				return err
			})
			if err == nil {
				return orchestrator.TaskResultRetryWait, &plan, nil
			}
		} else {
			err = e.persistAttemptResult(workflowID, attemptID, result)
			if err == nil {
				if result.Success {
					return orchestrator.TaskResultSuccess, nil, nil
				}
				return orchestrator.TaskResultFailure, nil, nil
			}
		}
		if errors.Is(err, repository.ErrVersionConflict) && retry < initialPersistMaxAttempts-1 {
			time.Sleep(initialRetryBackoff(retry, workflowID+":"+result.TaskID))
			continue
		}
		if markErr := e.markAttemptPersistenceFailure(workflowID, result.TaskID, attemptID, err); markErr != nil {
			return orchestrator.TaskResultFailure, nil, fmt.Errorf("persist task result: %w; persist failure marker: %v", err, markErr)
		}
		return orchestrator.TaskResultFailure, nil, fmt.Errorf("persist task result: %w", err)
	}
	return orchestrator.TaskResultFailure, nil, repository.ErrVersionConflict
}

func (e *Engine) persistTaskResultWithoutAttempt(workflowID string, result types.TaskResult) error {
	for retry := 0; retry < stateTransitionMaxAttempts; retry++ {
		current, err := e.getWorkflowTask(context.Background(), workflowID, result.TaskID)
		if err != nil {
			return err
		}
		if current.Status == types.TaskFinished || current.Status == types.TaskErrored || current.Status == types.TaskCancelled {
			return nil
		}
		now := time.Now().UTC()
		status := types.TaskErrored
		step := "error-before-attempt"
		if result.FailureKind == types.TaskFailureCancelled {
			status = types.TaskCancelled
			step = "cancelled-before-attempt"
		}
		_, err = e.stateStore.TransitionTaskStatus(context.Background(), repository.TaskStatusTransition{
			WorkflowID:      workflowID,
			TaskID:          result.TaskID,
			ExpectedVersion: current.Version,
			ToStatus:        status,
			CurrentStep:     step,
			Output:          result.Output,
			Error:           result.Error,
			FinishedAt:      &now,
			UpdatedAt:       now,
		})
		if err == nil {
			return nil
		}
		if !errors.Is(err, repository.ErrVersionConflict) || retry == stateTransitionMaxAttempts-1 {
			return err
		}
		time.Sleep(retryBackoff(retry))
	}
	return repository.ErrVersionConflict
}

func (e *Engine) persistAttemptResult(workflowID, attemptID string, result types.TaskResult) error {
	for retry := 0; retry < initialPersistMaxAttempts; retry++ {
		attempt, err := e.stateStore.GetTaskAttempt(context.Background(), attemptID)
		if err != nil {
			return err
		}
		if repository.IsTerminalTaskAttemptStatus(attempt.Status) {
			return fmt.Errorf("engine: attempt %s is already terminal (%s)", attemptID, attempt.Status)
		}
		current, err := e.getWorkflowTask(context.Background(), workflowID, result.TaskID)
		if err != nil {
			return err
		}
		attemptStatus, taskStatus, step, failureKind := taskResultOutcome(result)
		now := time.Now().UTC()
		err = e.stateStore.RunInTx(context.Background(), func(txCtx context.Context, tx repository.TxStore) error {
			if _, err := tx.TransitionTaskAttempt(txCtx, repository.TaskAttemptTransition{
				AttemptID:                attemptID,
				ExpectedVersion:          attempt.Version,
				ExpectedEngineInstanceID: e.instanceID,
				ToStatus:                 attemptStatus,
				FailureKind:              failureKind,
				ErrorSummary:             result.Error,
				Output:                   result.Output,
				ExitCode:                 result.ExitCode,
				ExitSignal:               result.ExitSignal,
				StartedAt:                result.StartedAt,
				FinishedAt:               &now,
				UpdatedAt:                now,
			}); err != nil {
				return err
			}
			_, err := tx.TransitionTaskStatus(txCtx, repository.TaskStatusTransition{
				WorkflowID:      workflowID,
				TaskID:          result.TaskID,
				ExpectedVersion: current.Version,
				ToStatus:        taskStatus,
				CurrentStep:     step,
				Output:          result.Output,
				Error:           result.Error,
				FinishedAt:      &now,
				UpdatedAt:       now,
			})
			return err
		})
		if err == nil {
			return nil
		}
		if errors.Is(err, repository.ErrVersionConflict) && retry < initialPersistMaxAttempts-1 {
			time.Sleep(initialRetryBackoff(retry, workflowID+":"+result.TaskID))
			continue
		}
		if errors.Is(err, repository.ErrTaskAttemptOwnerMismatch) || errors.Is(err, repository.ErrTaskAttemptNotFound) {
			return err
		}
		if markErr := e.markAttemptPersistenceFailure(workflowID, result.TaskID, attemptID, err); markErr != nil {
			return fmt.Errorf("persist task result: %w; persist failure marker: %v", err, markErr)
		}
		return fmt.Errorf("persist task result: %w", err)
	}
	return repository.ErrVersionConflict
}

func (e *Engine) markAttemptPersistenceFailure(workflowID, taskID, attemptID string, cause error) error {
	attempt, err := e.stateStore.GetTaskAttempt(context.Background(), attemptID)
	if err != nil {
		return err
	}
	if repository.IsTerminalTaskAttemptStatus(attempt.Status) {
		return nil
	}
	task, err := e.getWorkflowTask(context.Background(), workflowID, taskID)
	if err != nil {
		return err
	}
	if task.Status != types.TaskRunning && task.Status != types.TaskIdle {
		return fmt.Errorf("engine: cannot mark persistence failure for task in %s", task.Status)
	}
	now := time.Now().UTC()
	return e.stateStore.RunInTx(context.Background(), func(txCtx context.Context, tx repository.TxStore) error {
		if _, err := tx.TransitionTaskAttempt(txCtx, repository.TaskAttemptTransition{
			AttemptID:                attemptID,
			ExpectedVersion:          attempt.Version,
			ExpectedEngineInstanceID: e.instanceID,
			ToStatus:                 types.TaskAttemptPersistenceFailed,
			FailureKind:              types.TaskFailureStatePersistence,
			ErrorSummary:             cause.Error(),
			FinishedAt:               &now,
			UpdatedAt:                now,
		}); err != nil {
			return err
		}
		_, err := tx.TransitionTaskStatus(txCtx, repository.TaskStatusTransition{
			WorkflowID:      workflowID,
			TaskID:          taskID,
			ExpectedVersion: task.Version,
			ToStatus:        types.TaskErrored,
			CurrentStep:     "persistence-failed",
			Error:           cause.Error(),
			FinishedAt:      &now,
			UpdatedAt:       now,
		})
		return err
	})
}

func taskResultOutcome(result types.TaskResult) (types.TaskAttemptStatus, types.TaskStatus, string, types.TaskFailureKind) {
	if result.Success {
		return types.TaskAttemptSucceeded, types.TaskFinished, "finish", types.TaskFailureNone
	}
	kind := result.FailureKind
	if kind == types.TaskFailureNone {
		kind = types.TaskFailureExecution
	}
	switch kind {
	case types.TaskFailureStart:
		return types.TaskAttemptStartFailed, types.TaskErrored, "start-failed", kind
	case types.TaskFailureTimeout:
		return types.TaskAttemptTimedOut, types.TaskErrored, "timed-out", kind
	case types.TaskFailureCancelled:
		return types.TaskAttemptCancelled, types.TaskCancelled, "cancelled", kind
	case types.TaskFailureStatePersistence:
		return types.TaskAttemptPersistenceFailed, types.TaskErrored, "persistence-failed", kind
	case types.TaskFailureLost:
		return types.TaskAttemptLost, types.TaskErrored, "lost", kind
	case types.TaskFailureAbandoned:
		return types.TaskAttemptAbandoned, types.TaskErrored, "abandoned", kind
	default:
		return types.TaskAttemptFailed, types.TaskErrored, "error", kind
	}
}

func isTerminalWorkflowStatus(status types.WorkflowStatus) bool {
	return status == types.WorkflowCompleted || status == types.WorkflowFailed || status == types.WorkflowCancelled
}

// taskSnapshotToResult 将任务快照转换为对外返回的 TaskResult 视图。
func taskSnapshotToResult(task repository.WorkflowTask) types.TaskResult {
	result := types.TaskResult{
		ExecutorID: task.TaskID,
		TaskID:     task.TaskID,
		Output:     task.Output,
		Error:      task.Error,
	}
	switch task.Status {
	case types.TaskFinished:
		result.Success = true
	case types.TaskErrored:
		result.Success = false
	default:
		result.Success = false
	}
	return result
}
