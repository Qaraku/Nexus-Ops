// Package engine ties together the orchestrator, task executor, and tool
// registry into a single coordinating component. It manages the lifecycle
// of multiple concurrent workflows, each identified by a unique ID, and
// provides thread-safe access to workflow status and event streams.
package engine

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/nexus-ops/nexus-ops/internal/circuitbreaker"
	"github.com/nexus-ops/nexus-ops/internal/config"
	"github.com/nexus-ops/nexus-ops/internal/executor"
	"github.com/nexus-ops/nexus-ops/internal/memory"
	"github.com/nexus-ops/nexus-ops/internal/orchestrator"
	"github.com/nexus-ops/nexus-ops/internal/tools"
	"github.com/nexus-ops/nexus-ops/pkg/types"
)

// WorkflowState holds the runtime state of a single workflow execution.
type WorkflowState struct {
	ID      string
	Status  types.WorkflowStatus
	Results []types.TaskResult
	Error   string
	// subscribers is a list of channels that receive execution events
	// for this workflow (one per StreamEvents caller / WS client).
	subscribers []chan types.ExecutionEvent
}

// Engine is the top-level coordinator that manages workflow submissions,
// routes events to subscribers, and tracks workflow lifecycle.
type Engine struct {
	scheduler       *orchestrator.Scheduler
	registry        *tools.Registry
	memStore        memory.Store            // Optional memory store; nil disables persistence/search.
	breaker         *circuitbreaker.Breaker // Optional circuit breaker for tool execution.
	onCircuitReject func()                  // Called when a task execution is rejected by open breaker.
	logger          *slog.Logger
	cfg             config.OrchestratorConfig

	mu        sync.RWMutex
	workflows map[string]*WorkflowState
}

// New creates an Engine wired with the given config, tool registry, and logger.
// memStore is optional: pass nil to disable memory persistence/search.
func New(cfg config.OrchestratorConfig, registry *tools.Registry, logger *slog.Logger, memStore ...memory.Store) *Engine {
	var store memory.Store
	if len(memStore) > 0 {
		store = memStore[0]
	}

	e := &Engine{
		registry:  registry,
		memStore:  store,
		logger:    logger,
		cfg:       cfg,
		workflows: make(map[string]*WorkflowState),
	}

	// Build the executor function that the scheduler invokes per task.
	execFn := func(ctx context.Context, task orchestrator.TaskDef, events chan<- types.ExecutionEvent) types.TaskResult {
		x := executor.New(task.ID, registry, logger)
		if e.breaker != nil {
			x.SetCircuitBreaker(e.breaker)
		}
		if e.onCircuitReject != nil {
			x.OnCircuitReject(func(_ string, _ orchestrator.TaskType) {
				e.onCircuitReject()
			})
		}
		return x.Execute(ctx, task, events)
	}

	e.scheduler = orchestrator.NewScheduler(
		cfg.MaxConcurrentTasks,
		cfg.WorkflowTimeout,
		cfg.TaskTimeout,
		execFn,
		logger,
	)

	return e
}

// SetCircuitBreaker attaches a circuit breaker that will be propagated
// to all task executors created by the engine. Must be called before
// submitting workflows.
func (e *Engine) SetCircuitBreaker(cb *circuitbreaker.Breaker) {
	e.breaker = cb
}

// OnCircuitReject sets a callback invoked each time a tool execution is
// rejected by an open circuit breaker.
func (e *Engine) OnCircuitReject(fn func()) {
	e.onCircuitReject = fn
}

// SubmitWorkflow parses the YAML definition, registers the workflow, and
// begins asynchronous execution. Returns the generated workflow ID.
func (e *Engine) SubmitWorkflow(ctx context.Context, yamlData []byte) (string, error) {
	dag, err := orchestrator.ParseWorkflow(yamlData)
	if err != nil {
		return "", fmt.Errorf("engine: %w", err)
	}

	id := fmt.Sprintf("wf-%d", time.Now().UnixNano())

	state := &WorkflowState{
		ID:     id,
		Status: types.WorkflowPending,
	}

	e.mu.Lock()
	e.workflows[id] = state
	e.mu.Unlock()

	e.logger.Info("workflow submitted", "workflow_id", id)

	// Launch workflow execution in a background goroutine.
	// Use context.Background() so the workflow outlives the caller's RPC context.
	go e.runWorkflow(context.Background(), id, dag)

	return id, nil
}

// GetStatus returns a snapshot of the current workflow state. The returned
// value is a copy, safe to read without synchronization.
func (e *Engine) GetStatus(workflowID string) (WorkflowState, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()

	state, ok := e.workflows[workflowID]
	if !ok {
		return WorkflowState{}, fmt.Errorf("engine: workflow %q not found", workflowID)
	}
	// Return a shallow copy so callers never race with the background goroutine.
	snap := *state
	snap.Results = make([]types.TaskResult, len(state.Results))
	copy(snap.Results, state.Results)
	return snap, nil
}

// Subscribe creates a new event channel for the given workflow and returns
// it. The caller should read from the channel until it is closed (when the
// workflow completes). The returned cancel function removes the subscription.
// If the workflow has already completed, the channel is returned pre-closed.
func (e *Engine) Subscribe(workflowID string) (<-chan types.ExecutionEvent, func(), error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	state, ok := e.workflows[workflowID]
	if !ok {
		return nil, nil, fmt.Errorf("engine: workflow %q not found", workflowID)
	}

	ch := make(chan types.ExecutionEvent, 64)

	// If the workflow has already finished, close the channel immediately
	// so the caller doesn't block forever.
	if state.Status == types.WorkflowCompleted || state.Status == types.WorkflowFailed || state.Status == types.WorkflowCancelled {
		close(ch)
		return ch, func() {}, nil
	}

	state.subscribers = append(state.subscribers, ch)

	cancel := func() {
		e.mu.Lock()
		defer e.mu.Unlock()
		for i, sub := range state.subscribers {
			if sub == ch {
				state.subscribers = append(state.subscribers[:i], state.subscribers[i+1:]...)
				break
			}
		}
	}

	return ch, cancel, nil
}

// runWorkflow is the background goroutine that drives a workflow to completion.
func (e *Engine) runWorkflow(ctx context.Context, id string, dag *orchestrator.DAG) {
	e.setStatus(id, types.WorkflowRunning)

	// Internal event channel: the scheduler writes here, we fan-out to subscribers.
	events := make(chan types.ExecutionEvent, e.cfg.SchedulerBufferSize)

	// Fan-out goroutine: broadcast events to all subscribers.
	go func() {
		for ev := range events {
			e.broadcast(id, ev)
		}
		// Workflow done — close all subscriber channels.
		e.closeSubscribers(id)
	}()

	results, err := e.scheduler.Run(ctx, dag, events)
	close(events)

	e.mu.Lock()
	state := e.workflows[id]
	state.Results = results
	if err != nil {
		state.Status = types.WorkflowFailed
		state.Error = err.Error()
		e.logger.Error("workflow failed", "workflow_id", id, "error", err)
	} else {
		state.Status = types.WorkflowCompleted
		e.logger.Info("workflow completed", "workflow_id", id, "tasks", len(results))
	}
	e.mu.Unlock()
}

// broadcast sends an event to all active subscribers of a workflow.
// Non-blocking: if a subscriber's channel is full, the event is dropped.
func (e *Engine) broadcast(workflowID string, ev types.ExecutionEvent) {
	e.mu.RLock()
	defer e.mu.RUnlock()

	state, ok := e.workflows[workflowID]
	if !ok {
		return
	}
	for _, ch := range state.subscribers {
		select {
		case ch <- ev:
		default:
			// Subscriber too slow — drop to preserve liveness.
		}
	}
}

// closeSubscribers closes all subscriber channels for a workflow.
func (e *Engine) closeSubscribers(workflowID string) {
	e.mu.Lock()
	defer e.mu.Unlock()

	state, ok := e.workflows[workflowID]
	if !ok {
		return
	}
	for _, ch := range state.subscribers {
		close(ch)
	}
	state.subscribers = nil
}

// setStatus atomically updates a workflow's status.
func (e *Engine) setStatus(id string, status types.WorkflowStatus) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if state, ok := e.workflows[id]; ok {
		state.Status = status
	}
}
