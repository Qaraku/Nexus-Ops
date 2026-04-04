// Package orchestrator implements the core workflow DAG engine and a
// bounded task scheduler. It parses workflow definitions, resolves task
// dependencies, and dispatches work to worker goroutines with proper
// context propagation and backpressure control.
//
// Key components:
//   - DAG: Directed acyclic graph of task dependencies (dag.go)
//   - Scheduler: Bounded goroutine pool with fan-out/fan-in (scheduler.go)
package orchestrator
