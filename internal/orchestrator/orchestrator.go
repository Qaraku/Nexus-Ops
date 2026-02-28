// Package orchestrator implements the core workflow DAG engine and the
// agent scheduler. It is responsible for parsing workflow definitions,
// resolving task dependencies, and dispatching work to agent goroutines
// with proper context propagation and backpressure control.
package orchestrator
