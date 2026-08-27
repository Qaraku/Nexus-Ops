// Package orchestrator implements workflow DAG construction and bounded task
// scheduling. It resolves dependencies, dispatches ready tasks under local and
// shared concurrency limits, and delegates task execution through callbacks.
//
// Key components:
//   - DAG: mutable dependency state for one workflow run (dag.go)
//   - Scheduler: reusable scheduling policy and execution protocol (scheduler.go)
//   - TaskSlotLimiter: fair cross-workflow process capacity (slots.go)
package orchestrator
