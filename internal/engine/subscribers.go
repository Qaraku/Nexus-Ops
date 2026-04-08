package engine

import (
	"sync"

	"github.com/nexus-ops/nexus-ops/pkg/types"
)

// subscriberHub 负责管理工作流事件订阅关系。
// 该结构独立于 Engine 主逻辑，避免把并发控制与业务状态耦合在一起。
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
			// 订阅端慢消费时丢弃事件，优先保证主执行链路不会被阻塞。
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
