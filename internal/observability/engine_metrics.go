package observability

// EngineMetrics 聚合 Nexus-Ops 的应用级 Prometheus 指标。
// 通过 NewEngineMetrics 创建后，按需注入到各组件进行埋点。
type EngineMetrics struct {
	// Registry 持有完整指标注册表（/metrics 导出需要）。
	Registry *Registry

	// WorkflowsSubmitted 统计提交到引擎的工作流总数。
	WorkflowsSubmitted *Counter

	// WorkflowsCompleted 按状态统计完成的工作流总数。
	WorkflowsCompleted *Counter

	// WorkflowDuration 记录工作流端到端执行耗时（秒）。
	WorkflowDuration *Histogram

	// TasksExecuted 按状态统计任务执行次数。
	TasksExecuted *Counter

	// TaskDuration 记录单任务执行耗时（秒）。
	TaskDuration *Histogram

	// ToolInvocations 按工具名与结果统计工具调用次数。
	ToolInvocations *Counter

	// ToolDuration 记录各工具调用耗时（秒）。
	ToolDuration *Histogram

	// GRPCRequests 按方法统计 gRPC 请求次数。
	GRPCRequests *Counter

	// ActiveWorkflows 表示当前运行中的工作流数量。
	// 严格语义更接近 gauge，这里为简化实现使用可增减计数器模型。
	ActiveWorkflows *Counter

	// RateLimited 按方法统计被限流拒绝的请求总数。
	RateLimited *Counter

	// CircuitBreakerTrips 按熔断器名称统计从 Closed 切换到 Open 的次数。
	CircuitBreakerTrips *Counter

	// CircuitBreakerRejections 按熔断器名称统计 Open 状态下的拒绝次数。
	CircuitBreakerRejections *Counter
}

// NewEngineMetrics 注册并返回整套引擎指标。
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
			"Total number of tasks executed, labeled by status",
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
