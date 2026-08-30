package engine

import (
	"context"
	"fmt"
	"sync"

	"github.com/nexus-ops/nexus-ops/pkg/types"
)

// subscriberHub owns the in-process workflow event subscription registry.
// It keeps subscriber concurrency control out of the workflow state machine.
type subscriberHub struct {
	mu          sync.RWMutex
	subscribers map[string]map[chan types.ExecutionEvent]struct{}
	closed      map[string]bool
}

func newSubscriberHub() *subscriberHub {
	return &subscriberHub{
		subscribers: make(map[string]map[chan types.ExecutionEvent]struct{}),
		closed:      make(map[string]bool),
	}
}

// Subscribe returns a best-effort live event stream for a workflow. Slow
// subscribers may miss events; durable execution history comes from TaskLog.
// Terminal workflows return an already-closed channel because no new live
// execution events can arrive.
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

func (h *subscriberHub) openWorkflow(workflowID string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.closed, workflowID)
}

func (h *subscriberHub) add(workflowID string, ch chan types.ExecutionEvent) bool {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.closed[workflowID] {
		close(ch)
		return false
	}

	group := h.subscribers[workflowID]
	if group == nil {
		group = make(map[chan types.ExecutionEvent]struct{})
		h.subscribers[workflowID] = group
	}
	group[ch] = struct{}{}
	return true
}

func (h *subscriberHub) remove(workflowID string, ch chan types.ExecutionEvent) {
	h.mu.Lock()
	defer h.mu.Unlock()

	group, ok := h.subscribers[workflowID]
	if !ok {
		return
	}
	delete(group, ch)
	if len(group) == 0 {
		delete(h.subscribers, workflowID)
	}
}

func (h *subscriberHub) broadcast(workflowID string, ev types.ExecutionEvent) {
	h.mu.RLock()
	defer h.mu.RUnlock()

	group, ok := h.subscribers[workflowID]
	if !ok {
		return
	}
	for ch := range group {
		select {
		case ch <- ev:
		default:
			// Drop events for slow subscribers so the execution path never blocks.
		}
	}
}

func (h *subscriberHub) closeWorkflow(workflowID string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	group, ok := h.subscribers[workflowID]
	if ok {
		for ch := range group {
			close(ch)
		}
		delete(h.subscribers, workflowID)
	}
	h.closed[workflowID] = true
}
