package orchestrator

import (
	"context"
	"errors"
	"sync"
)

// TaskSlotSnapshot is a point-in-time view of the single-Engine task pool.
// It intentionally describes process slots, not CPU or memory reservations.
type TaskSlotSnapshot struct {
	Capacity int
	InUse    int
	Waiting  int
}

type taskSlotWaiter struct {
	workflowID string
	ready      chan struct{}
	granted    bool
	queued     bool
}

// TaskSlotLimiter is a shared, single-process task pool. Waiters are FIFO per
// workflow and the next available slot rotates across waiting workflows. This
// prevents one wide DAG from monopolising the Engine's global capacity while
// preserving parallelism for a workflow that is the only active one.
//
// It is not a distributed lease and must be owned by exactly one Engine.
type TaskSlotLimiter struct {
	mu          sync.Mutex
	capacity    int
	inUse       int
	queues      map[string][]*taskSlotWaiter
	order       []string
	lastGranted string
	observer    func(TaskSlotSnapshot)
}

// NewTaskSlotLimiter creates a shared limiter with a positive process-slot
// capacity. A nil limiter remains useful to Scheduler tests, but production
// Engine construction always supplies one.
func NewTaskSlotLimiter(capacity int) (*TaskSlotLimiter, error) {
	if capacity <= 0 {
		return nil, errors.New("orchestrator: task slot capacity must be positive")
	}
	return &TaskSlotLimiter{capacity: capacity, queues: make(map[string][]*taskSlotWaiter)}, nil
}

// SetObserver installs the single-process resource observer used by Engine
// metrics. The callback always runs after the limiter mutex is released, so it
// may safely read metrics or logs without blocking future acquisitions.
func (l *TaskSlotLimiter) SetObserver(observer func(TaskSlotSnapshot)) {
	if l == nil {
		return
	}
	l.mu.Lock()
	l.observer = observer
	snapshot := l.snapshotLocked()
	l.mu.Unlock()
	if observer != nil {
		observer(snapshot)
	}
}

// Acquire reserves one global task slot for workflowID. If the caller is
// cancelled while queued, no slot is consumed. A cancellation racing with a
// grant returns success so the caller owns—and will release—the granted slot.
func (l *TaskSlotLimiter) Acquire(ctx context.Context, workflowID string) error {
	if l == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if workflowID == "" {
		workflowID = "_"
	}

	l.mu.Lock()
	if l.inUse < l.capacity && len(l.order) == 0 {
		l.inUse++
		l.lastGranted = workflowID
		observer, snapshot := l.changeLocked()
		l.mu.Unlock()
		notifyTaskSlots(observer, snapshot)
		return nil
	}
	waiter := &taskSlotWaiter{workflowID: workflowID, ready: make(chan struct{}), queued: true}
	l.queues[workflowID] = append(l.queues[workflowID], waiter)
	if len(l.queues[workflowID]) == 1 {
		l.order = append(l.order, workflowID)
	}
	l.dispatchLocked()
	observer, snapshot := l.changeLocked()
	l.mu.Unlock()
	notifyTaskSlots(observer, snapshot)

	select {
	case <-waiter.ready:
		return nil
	case <-ctx.Done():
		l.mu.Lock()
		if waiter.granted {
			l.mu.Unlock()
			return nil
		}
		if waiter.queued {
			l.removeWaiterLocked(waiter)
			l.dispatchLocked()
		}
		observer, snapshot := l.changeLocked()
		l.mu.Unlock()
		notifyTaskSlots(observer, snapshot)
		return ctx.Err()
	}
}

// Release returns one previously acquired slot and wakes the next fairly
// selected workflow. It panics on an internal over-release because silently
// exceeding the configured global bound would be less safe than failing fast.
func (l *TaskSlotLimiter) Release() {
	if l == nil {
		return
	}
	l.mu.Lock()
	if l.inUse == 0 {
		l.mu.Unlock()
		panic("orchestrator: task slot released without acquire")
	}
	l.inUse--
	l.dispatchLocked()
	observer, snapshot := l.changeLocked()
	l.mu.Unlock()
	notifyTaskSlots(observer, snapshot)
}

// Snapshot returns capacity, occupied slots and queued tasks for metrics and
// deterministic tests.
func (l *TaskSlotLimiter) Snapshot() TaskSlotSnapshot {
	if l == nil {
		return TaskSlotSnapshot{}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.snapshotLocked()
}

func (l *TaskSlotLimiter) snapshotLocked() TaskSlotSnapshot {
	waiting := 0
	for _, queue := range l.queues {
		waiting += len(queue)
	}
	return TaskSlotSnapshot{Capacity: l.capacity, InUse: l.inUse, Waiting: waiting}
}

func (l *TaskSlotLimiter) changeLocked() (func(TaskSlotSnapshot), TaskSlotSnapshot) {
	return l.observer, l.snapshotLocked()
}

func notifyTaskSlots(observer func(TaskSlotSnapshot), snapshot TaskSlotSnapshot) {
	if observer != nil {
		observer(snapshot)
	}
}

func (l *TaskSlotLimiter) dispatchLocked() {
	for l.inUse < l.capacity && len(l.order) > 0 {
		idx := l.nextWorkflowIndexLocked()
		workflowID := l.order[idx]
		queue := l.queues[workflowID]
		waiter := queue[0]
		queue = queue[1:]
		if len(queue) == 0 {
			delete(l.queues, workflowID)
			l.order = append(l.order[:idx], l.order[idx+1:]...)
		} else {
			l.queues[workflowID] = queue
		}
		waiter.queued = false
		waiter.granted = true
		l.inUse++
		l.lastGranted = workflowID
		close(waiter.ready)
	}
}

func (l *TaskSlotLimiter) nextWorkflowIndexLocked() int {
	if len(l.order) == 1 || l.lastGranted == "" {
		return 0
	}
	for index, workflowID := range l.order {
		if workflowID == l.lastGranted {
			return (index + 1) % len(l.order)
		}
	}
	return 0
}

func (l *TaskSlotLimiter) removeWaiterLocked(target *taskSlotWaiter) {
	queue := l.queues[target.workflowID]
	for index, waiter := range queue {
		if waiter != target {
			continue
		}
		queue = append(queue[:index], queue[index+1:]...)
		target.queued = false
		if len(queue) > 0 {
			l.queues[target.workflowID] = queue
			return
		}
		delete(l.queues, target.workflowID)
		for orderIndex, workflowID := range l.order {
			if workflowID == target.workflowID {
				l.order = append(l.order[:orderIndex], l.order[orderIndex+1:]...)
				return
			}
		}
		return
	}
}
