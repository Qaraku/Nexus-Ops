package observability

// EngineMetrics holds all application-level Prometheus metrics for the
// Nexus-Ops engine. Create via NewEngineMetrics and pass to components
// that need instrumentation.
type EngineMetrics struct {
	// Registry holds the full metric registry (needed for /metrics handler).
	Registry *Registry

	// WorkflowsSubmitted counts workflows submitted to the engine.
	WorkflowsSubmitted *Counter

	// WorkflowsCompleted counts successfully completed workflows, by status.
	WorkflowsCompleted *Counter

	// WorkflowDuration tracks end-to-end workflow execution duration in seconds.
	WorkflowDuration *Histogram

	// TasksExecuted counts individual agent tasks executed, by status.
	TasksExecuted *Counter

	// TaskDuration tracks per-task execution duration in seconds.
	TaskDuration *Histogram

	// ToolInvocations counts tool calls, labeled by tool name and success/error.
	ToolInvocations *Counter

	// ToolDuration tracks per-tool execution duration in seconds.
	ToolDuration *Histogram

	// GRPCRequests counts gRPC requests, labeled by method.
	GRPCRequests *Counter

	// ActiveWorkflows tracks the number of currently running workflows.
	// (Technically a gauge, modeled as counter with inc/dec for simplicity.)
	ActiveWorkflows *Counter

	// RateLimited counts requests rejected by the rate limiter, labeled by method.
	RateLimited *Counter

	// CircuitBreakerTrips counts the number of times a circuit breaker
	// has tripped from Closed to Open, labeled by breaker name.
	CircuitBreakerTrips *Counter

	// CircuitBreakerRejections counts requests rejected because the
	// circuit breaker was open, labeled by breaker name.
	CircuitBreakerRejections *Counter
}

// NewEngineMetrics registers all engine metrics and returns the collection.
func NewEngineMetrics() *EngineMetrics {
	r := NewRegistry()

	return &EngineMetrics{
		Registry: r,

		WorkflowsSubmitted: r.MustRegisterCounter(
			"nexus_workflows_submitted_total",
			"Total number of workflows submitted to the engine",
		),
		WorkflowsCompleted: r.MustRegisterCounter(
			"nexus_workflows_completed_total",
			"Total number of workflows completed, labeled by status",
		),
		WorkflowDuration: r.MustRegisterHistogram(
			"nexus_workflow_duration_seconds",
			"End-to-end workflow execution duration in seconds",
			DefaultDurationBuckets,
		),
		TasksExecuted: r.MustRegisterCounter(
			"nexus_tasks_executed_total",
			"Total number of agent tasks executed, labeled by status",
		),
		TaskDuration: r.MustRegisterHistogram(
			"nexus_task_duration_seconds",
			"Per-task execution duration in seconds",
			DefaultDurationBuckets,
		),
		ToolInvocations: r.MustRegisterCounter(
			"nexus_tool_invocations_total",
			"Total number of tool calls, labeled by tool and result",
		),
		ToolDuration: r.MustRegisterHistogram(
			"nexus_tool_duration_seconds",
			"Per-tool execution duration in seconds",
			DefaultDurationBuckets,
		),
		GRPCRequests: r.MustRegisterCounter(
			"nexus_grpc_requests_total",
			"Total gRPC requests, labeled by method",
		),
		ActiveWorkflows: r.MustRegisterCounter(
			"nexus_active_workflows",
			"Number of currently running workflows",
		),
		RateLimited: r.MustRegisterCounter(
			"nexus_rate_limited_total",
			"Total requests rejected by the rate limiter, labeled by method",
		),
		CircuitBreakerTrips: r.MustRegisterCounter(
			"nexus_circuit_breaker_trips_total",
			"Total circuit breaker trips from Closed to Open, labeled by name",
		),
		CircuitBreakerRejections: r.MustRegisterCounter(
			"nexus_circuit_breaker_rejections_total",
			"Total requests rejected by an open circuit breaker, labeled by name",
		),
	}
}
