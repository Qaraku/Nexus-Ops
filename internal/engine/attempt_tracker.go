package engine

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/nexus-ops/nexus-ops/pkg/types"
)

// attemptTracker owns process-local bookkeeping for task attempts. Durable
// attempt state remains in repository.Store. The tracker links an actively
// scheduled workflow/task to its attempt ID and keeps bounded stdout/stderr
// retention state until workflow event fan-out has drained.
type attemptTracker struct {
	activeMu sync.RWMutex
	active   map[string]map[string]string

	logsMu       sync.Mutex
	logRetention map[string]*attemptLogRetention
}

// attemptLogRetention keeps process-local stdout/stderr retention state for one attempt.
// The first half of the byte budget is persisted immediately; the second half
// is a rolling tail buffer until the workflow retention state is flushed.
type attemptLogRetention struct {
	workflowID string
	taskID     string

	headLimit  int
	tailLimit  int
	headBytes  int
	tailBytes  int
	headClosed bool

	tail          []types.ExecutionEvent
	droppedBytes  int
	droppedEvents int
	markerAt      time.Time
}

// attemptLogFlush transfers retained tail state from attemptTracker back to Engine for persistence.
type attemptLogFlush struct {
	workflowID string
	taskID     string
	attemptID  string

	tail          []types.ExecutionEvent
	droppedBytes  int
	droppedEvents int
	markerAt      time.Time
}

func newAttemptTracker() attemptTracker {
	return attemptTracker{
		active:       make(map[string]map[string]string),
		logRetention: make(map[string]*attemptLogRetention),
	}
}

// remember registers the active attempt and initializes its log-retention budget.
func (r *attemptTracker) remember(workflowID, taskID, attemptID string, logLimit int) {
	r.activeMu.Lock()
	byTask := r.active[workflowID]
	if byTask == nil {
		byTask = make(map[string]string)
		r.active[workflowID] = byTask
	}
	byTask[taskID] = attemptID
	r.activeMu.Unlock()

	headLimit := logLimit / 2
	if headLimit == 0 {
		headLimit = logLimit
	}
	r.logsMu.Lock()
	r.logRetention[attemptID] = &attemptLogRetention{
		workflowID: workflowID,
		taskID:     taskID,
		headLimit:  headLimit,
		tailLimit:  logLimit - headLimit,
	}
	r.logsMu.Unlock()
}

// activeID returns the currently registered attempt for one workflow task.
func (r *attemptTracker) activeID(workflowID, taskID string) (string, bool) {
	r.activeMu.RLock()
	defer r.activeMu.RUnlock()
	attemptID, ok := r.active[workflowID][taskID]
	return attemptID, ok
}

// forget removes only the active-attempt lookup; retained log state is flushed separately.
func (r *attemptTracker) forget(workflowID, taskID string) {
	r.activeMu.Lock()
	defer r.activeMu.Unlock()
	byTask := r.active[workflowID]
	if byTask == nil {
		return
	}
	delete(byTask, taskID)
	if len(byTask) == 0 {
		delete(r.active, workflowID)
	}
}

// retainOutputEvent applies the bounded stdout/stderr policy for one attempt.
// true means the caller should persist the event immediately as part of the
// retained head. false means the event is buffered in the rolling tail.
func (r *attemptTracker) retainOutputEvent(attemptID string, ev types.ExecutionEvent) (bool, error) {
	if attemptID == "" {
		return false, errors.New("engine: output event missing attempt id")
	}
	if len(ev.Content) == 0 {
		return true, nil
	}

	r.logsMu.Lock()
	defer r.logsMu.Unlock()

	retention := r.logRetention[attemptID]
	if retention == nil {
		return false, fmt.Errorf("engine: missing log retention for attempt %q", attemptID)
	}

	bytes := len(ev.Content)
	if !retention.headClosed && retention.headBytes+bytes <= retention.headLimit {
		retention.headBytes += bytes
		return true, nil
	}
	retention.headClosed = true

	retention.tail = append(retention.tail, ev)
	retention.tailBytes += bytes
	for retention.tailBytes > retention.tailLimit && len(retention.tail) > 0 {
		dropped := retention.tail[0]
		retention.tail = retention.tail[1:]
		droppedBytes := len(dropped.Content)
		retention.tailBytes -= droppedBytes
		retention.droppedBytes += droppedBytes
		retention.droppedEvents++
		if retention.markerAt.IsZero() {
			retention.markerAt = dropped.Timestamp
		}
	}
	return false, nil
}

// flushLogRetention removes workflow-scoped retention state and returns the
// tail events that Engine still needs to persist after fan-out has drained.
func (r *attemptTracker) flushLogRetention(workflowID string) []attemptLogFlush {
	r.logsMu.Lock()
	defer r.logsMu.Unlock()

	flushes := make([]attemptLogFlush, 0)
	for attemptID, retention := range r.logRetention {
		if retention.workflowID != workflowID {
			continue
		}
		flushes = append(flushes, attemptLogFlush{
			workflowID:    workflowID,
			taskID:        retention.taskID,
			attemptID:     attemptID,
			tail:          append([]types.ExecutionEvent(nil), retention.tail...),
			droppedBytes:  retention.droppedBytes,
			droppedEvents: retention.droppedEvents,
			markerAt:      retention.markerAt,
		})
		delete(r.logRetention, attemptID)
	}
	return flushes
}
