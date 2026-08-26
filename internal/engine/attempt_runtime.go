package engine

import "sync"

// attemptRuntime owns process-local bookkeeping for task attempts. Durable
// attempt state remains in repository.Store; this component only links an
// actively scheduled workflow/task to its attempt ID and bounds in-memory
// knowledge used while persisting streamed logs.
type attemptRuntime struct {
	activeMu sync.RWMutex
	active   map[string]map[string]string

	logsMu     sync.Mutex
	logBudgets map[string]*attemptLogBudget
}

// attemptLogBudget intentionally outlives the active lookup until workflow
// event fan-out has drained, so late log events still share the same budget.
type attemptLogBudget struct {
	workflowID string
	usedBytes  int
	truncated  bool
}

func newAttemptRuntime() attemptRuntime {
	return attemptRuntime{
		active:     make(map[string]map[string]string),
		logBudgets: make(map[string]*attemptLogBudget),
	}
}

func (r *attemptRuntime) remember(workflowID, taskID, attemptID string) {
	r.activeMu.Lock()
	byTask := r.active[workflowID]
	if byTask == nil {
		byTask = make(map[string]string)
		r.active[workflowID] = byTask
	}
	byTask[taskID] = attemptID
	r.activeMu.Unlock()

	r.logsMu.Lock()
	if _, exists := r.logBudgets[attemptID]; !exists {
		r.logBudgets[attemptID] = &attemptLogBudget{workflowID: workflowID}
	}
	r.logsMu.Unlock()
}

func (r *attemptRuntime) activeID(workflowID, taskID string) (string, bool) {
	r.activeMu.RLock()
	defer r.activeMu.RUnlock()
	attemptID, ok := r.active[workflowID][taskID]
	return attemptID, ok
}

func (r *attemptRuntime) forget(workflowID, taskID string) {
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

// reserveLogBytes reports whether event content can still be persisted and
// whether the caller should emit the one-time truncation marker.
func (r *attemptRuntime) reserveLogBytes(workflowID, attemptID string, bytes, limit int) (persist bool, marker bool) {
	if attemptID == "" {
		return true, false
	}
	r.logsMu.Lock()
	defer r.logsMu.Unlock()
	budget := r.logBudgets[attemptID]
	if budget == nil {
		budget = &attemptLogBudget{workflowID: workflowID}
		r.logBudgets[attemptID] = budget
	}
	if budget.truncated {
		return false, false
	}
	if bytes <= 0 || budget.usedBytes+bytes <= limit {
		budget.usedBytes += bytes
		return true, false
	}
	budget.truncated = true
	return false, true
}

func (r *attemptRuntime) clearLogBudgets(workflowID string) {
	r.logsMu.Lock()
	defer r.logsMu.Unlock()
	for attemptID, budget := range r.logBudgets {
		if budget.workflowID == workflowID {
			delete(r.logBudgets, attemptID)
		}
	}
}
