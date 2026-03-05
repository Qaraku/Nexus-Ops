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

	"github.com/nexus-ops/nexus-ops/internal/config"
	"github.com/nexus-ops/nexus-ops/internal/engine"
	"github.com/nexus-ops/nexus-ops/internal/memory"
	"github.com/nexus-ops/nexus-ops/internal/tools"
	"github.com/nexus-ops/nexus-ops/internal/tools/loganalyzer"
	"github.com/nexus-ops/nexus-ops/internal/tools/metrics"
	"github.com/nexus-ops/nexus-ops/internal/tools/shell"
	grpctransport "github.com/nexus-ops/nexus-ops/internal/transport/grpc"
	"github.com/nexus-ops/nexus-ops/internal/transport/ws"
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

	if cfg.Tools.Shell.Enabled {
		registry.Register(shell.New(cfg.Tools.Shell.AllowedCommands, cfg.Tools.Shell.Timeout))
	}
	registry.Register(loganalyzer.New(cfg.Tools.Logs.BasePath, cfg.Tools.Logs.MaxLines))
	registry.Register(metrics.New())

	logger.Info("tool registry initialized", "tools", registry.List())

	// --- 4. Initialize memory store (optional) ---
	var memStore memory.Store
	if cfg.Memory.Enabled {
		embedder := memory.NewHashEmbedder(cfg.Memory.EmbeddingDim)
		client := memory.NewQdrantClient(cfg.Memory.QdrantAddr, cfg.Memory.CollectionName)
		vs, err := memory.NewVectorStore(embedder, client, logger)
		if err != nil {
			logger.Warn("memory store unavailable, running without RAG", "error", err)
		} else {
			memStore = vs
			logger.Info("memory store initialized",
				"qdrant", cfg.Memory.QdrantAddr,
				"collection", cfg.Memory.CollectionName,
				"dim", cfg.Memory.EmbeddingDim,
			)
		}
	}

	// --- 5. Initialize the engine ---
	eng := engine.New(cfg.Orchestrator, registry, logger, memStore)

	// --- 6. Start gRPC server ---
	grpcSrv := grpctransport.NewServer(eng, logger)
	go func() {
		if err := grpcSrv.Serve(cfg.Server.GRPCPort); err != nil {
			logger.Error("gRPC server error", "error", err)
			os.Exit(1)
		}
	}()

	// --- 7. Start WebSocket gateway ---
	wsGateway := ws.NewGateway(eng, logger)
	go func() {
		if err := wsGateway.Serve(cfg.Server.WSPort); err != nil {
			logger.Error("WebSocket gateway error", "error", err)
			os.Exit(1)
		}
	}()

	logger.Info("nexus-ops server ready",
		"grpc", fmt.Sprintf(":%d", cfg.Server.GRPCPort),
		"ws", fmt.Sprintf(":%d", cfg.Server.WSPort),
	)

	// --- 8. Block on OS signal for graceful shutdown ---
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()

	logger.Info("shutdown signal received, draining connections...")
	grpcSrv.GracefulStop()
	wsGateway.Shutdown(context.Background())
	if memStore != nil {
		memStore.Close()
	}
	logger.Info("nexus-ops server stopped")
}
