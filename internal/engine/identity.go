package engine

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"time"
)

// nextWorkflowID preserves the wf-<decimal> format while preventing collisions
// between goroutines that generate IDs in the same Unix nanosecond.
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
	// crypto/rand failures are rare; the fallback only needs process-local uniqueness.
	return fmt.Sprintf("eng-fallback-%d", time.Now().UnixNano())
}

// InstanceID identifies this Engine process for attempt ownership and recovery.
// It is not a distributed lease or multi-instance claim.
func (e *Engine) InstanceID() string {
	return e.instanceID
}
