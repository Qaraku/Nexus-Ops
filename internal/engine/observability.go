package engine

import (
	"github.com/nexus-ops/nexus-ops/internal/observability"
	"github.com/nexus-ops/nexus-ops/internal/orchestrator"
)

// SetMetrics attaches Engine metrics. Passing nil disables metric collection
// without changing workflow execution behavior.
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
