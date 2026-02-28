// Package main is the entry point for the Nexus-Ops engine server.
// It initializes configuration, wires dependencies, and starts the
// gRPC control plane and WebSocket streaming gateway.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/nexus-ops/nexus-ops/internal/agent"
	"github.com/nexus-ops/nexus-ops/internal/config"
	"github.com/nexus-ops/nexus-ops/internal/orchestrator"
	"github.com/nexus-ops/nexus-ops/internal/tools"
	"github.com/nexus-ops/nexus-ops/pkg/types"
)

func main() {
	cfgPath := flag.String("config", "configs/config.yaml", "Path to configuration file")
	flag.Parse()

	// --- 1. Load configuration ---
	cfg, err := config.Load(*cfgPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "fatal: %v\n", err)
		os.Exit(1)
	}

	// --- 2. Initialize structured logger ---
	var level slog.Level
	switch cfg.Server.LogLevel {
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: level}))
	slog.SetDefault(logger)

	logger.Info("nexus-ops server starting",
		"grpc_port", cfg.Server.GRPCPort,
		"ws_port", cfg.Server.WSPort,
		"max_agents", cfg.Orchestrator.MaxConcurrentAgents,
	)

	// --- 3. Initialize tool registry ---
	registry := tools.NewRegistry()
	// TODO: Register real DevOps tools (shell, metrics, logs) here.
	logger.Info("tool registry initialized", "tools", registry.List())

	// --- 4. Build the agent function that the scheduler will call ---
	agentFn := func(ctx context.Context, task orchestrator.TaskDef, events chan<- types.ReasoningEvent) types.TaskResult {
		a := agent.New(task.ID, registry, logger, 10)
		return a.Run(ctx, task.Prompt, task.Tools, events)
	}

	// --- 5. Initialize the scheduler ---
	sched := orchestrator.NewScheduler(
		cfg.Orchestrator.MaxConcurrentAgents,
		cfg.Orchestrator.WorkflowTimeout,
		agentFn,
		logger,
	)

	// --- 6. Demo: run a sample workflow to prove the engine works ---
	sampleWorkflow := `
name: demo-sre-workflow
tasks:
  - id: gather-info
    agent: sre
    prompt: "Gather system health information"
    tools: []
  - id: analyze
    agent: sre
    prompt: "Analyze the gathered metrics"
    tools: []
    depends_on: [gather-info]
  - id: report
    agent: sre
    prompt: "Generate incident summary report"
    tools: []
    depends_on: [analyze]
`
	dag, err := orchestrator.ParseWorkflow([]byte(sampleWorkflow))
	if err != nil {
		logger.Error("failed to parse demo workflow", "error", err)
		os.Exit(1)
	}

	events := make(chan types.ReasoningEvent, cfg.Orchestrator.SchedulerBufferSize)

	// Stream reasoning events to stdout in a separate goroutine.
	go func() {
		for ev := range events {
			logger.Info("reasoning",
				"agent", ev.AgentID,
				"step", ev.Step,
				"content", ev.Content,
			)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	logger.Info("executing demo workflow")
	results, err := sched.Run(ctx, dag, events)
	close(events)

	if err != nil {
		logger.Error("workflow failed", "error", err)
		os.Exit(1)
	}

	for _, r := range results {
		logger.Info("task result",
			"task", r.TaskID,
			"success", r.Success,
			"output", r.Output,
			"duration", r.Duration,
		)
	}

	// TODO: Start gRPC server (transport/grpc)
	// TODO: Start WebSocket gateway (transport/ws)
	// TODO: Block on OS signal for graceful shutdown

	logger.Info("nexus-ops engine demo complete")
}
