// Package orchestrator implements the core workflow DAG engine and the
// agent scheduler. It is responsible for parsing workflow definitions,
// resolving task dependencies, and dispatching work to agent goroutines
// with proper context propagation and backpressure control.
//
// Key components:
//   - DAG: Directed acyclic graph of task dependencies (dag.go)
//   - Scheduler: Bounded goroutine pool with fan-out/fan-in (scheduler.go)
package orchestrator
