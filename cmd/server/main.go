// Package main is the entry point for the Nexus-Ops engine server.
// It initializes configuration, wires dependencies, and starts the
// gRPC control plane, WebSocket streaming gateway, health probes,
// and Prometheus metrics endpoint.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/nexus-ops/nexus-ops/internal/config"
	"github.com/nexus-ops/nexus-ops/internal/engine"
	"github.com/nexus-ops/nexus-ops/internal/health"
	"github.com/nexus-ops/nexus-ops/internal/memory"
	"github.com/nexus-ops/nexus-ops/internal/middleware"
	"github.com/nexus-ops/nexus-ops/internal/observability"
	"github.com/nexus-ops/nexus-ops/internal/tools"
	"github.com/nexus-ops/nexus-ops/internal/tools/loganalyzer"
	"github.com/nexus-ops/nexus-ops/internal/tools/metrics"
	"github.com/nexus-ops/nexus-ops/internal/tools/shell"
	grpctransport "github.com/nexus-ops/nexus-ops/internal/transport/grpc"
	"github.com/nexus-ops/nexus-ops/internal/transport/ws"
	"google.golang.org/grpc"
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
		"health_port", cfg.Server.HealthPort,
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

	// --- 5. Initialize observability ---
	engineMetrics := observability.NewEngineMetrics()
	logger.Info("observability metrics registered")

	// --- 6. Initialize the engine ---
	eng := engine.New(cfg.Orchestrator, registry, logger, memStore)

	// --- 7. Start health server (liveness + readiness + metrics) ---
	healthSrv := health.New(logger)

	// Readiness check: Qdrant availability (if memory is enabled).
	if memStore != nil {
		healthSrv.AddCheck("qdrant", func(ctx context.Context) error {
			_, err := http.Get(fmt.Sprintf("http://%s/readyz", cfg.Memory.QdrantAddr))
			return err
		})
	}

	go func() {
		mux := http.NewServeMux()
		mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
			healthSrv.HandleLiveness(w, r)
		})
		mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
			healthSrv.HandleReadiness(w, r)
		})
		mux.HandleFunc("/metrics", engineMetrics.Registry.Handler())

		srv := &http.Server{
			Addr:         fmt.Sprintf(":%d", cfg.Server.HealthPort),
			Handler:      mux,
			ReadTimeout:  5 * time.Second,
			WriteTimeout: 5 * time.Second,
		}
		logger.Info("health+metrics server listening", "port", cfg.Server.HealthPort)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("health server error", "error", err)
		}
	}()

	// --- 8. Start gRPC server with interceptors ---
	grpcSrv := grpctransport.NewServer(eng, logger,
		grpc.ChainUnaryInterceptor(middleware.UnaryRequestID(logger)),
		grpc.ChainStreamInterceptor(middleware.StreamRequestID(logger)),
	)
	go func() {
		if err := grpcSrv.Serve(cfg.Server.GRPCPort); err != nil {
			logger.Error("gRPC server error", "error", err)
			os.Exit(1)
		}
	}()

	// --- 9. Start WebSocket gateway ---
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
		"health", fmt.Sprintf(":%d", cfg.Server.HealthPort),
	)

	// --- 10. Block on OS signal for graceful shutdown ---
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
