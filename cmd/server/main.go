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

	"github.com/nexus-ops/nexus-ops/internal/circuitbreaker"
	"github.com/nexus-ops/nexus-ops/internal/config"
	"github.com/nexus-ops/nexus-ops/internal/engine"
	"github.com/nexus-ops/nexus-ops/internal/health"
	"github.com/nexus-ops/nexus-ops/internal/memory"
	"github.com/nexus-ops/nexus-ops/internal/middleware"
	"github.com/nexus-ops/nexus-ops/internal/observability"
	"github.com/nexus-ops/nexus-ops/internal/ratelimit"
	"github.com/nexus-ops/nexus-ops/internal/repository"
	repoinmemory "github.com/nexus-ops/nexus-ops/internal/repository/inmemory"
	repomysql "github.com/nexus-ops/nexus-ops/internal/repository/mysql"
	"github.com/nexus-ops/nexus-ops/internal/tools"
	"github.com/nexus-ops/nexus-ops/internal/tools/loganalyzer"
	"github.com/nexus-ops/nexus-ops/internal/tools/metrics"
	"github.com/nexus-ops/nexus-ops/internal/tools/shell"
	grpctransport "github.com/nexus-ops/nexus-ops/internal/transport/grpc"
	httpwebhook "github.com/nexus-ops/nexus-ops/internal/transport/http/webhook"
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
		"max_tasks", cfg.Orchestrator.MaxConcurrentTasks,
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
			logger.Warn("memory store unavailable, continuing without memory persistence", "error", err)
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

	// --- 5a. Initialize rate limiter ---
	rlRate := cfg.RateLimit.Rate
	if rlRate <= 0 {
		rlRate = 100 // default: 100 req/s
	}
	rlBurst := cfg.RateLimit.Burst
	if rlBurst <= 0 {
		rlBurst = 200 // default: burst of 200
	}
	limiter := ratelimit.New(rlRate, rlBurst)
	logger.Info("rate limiter initialized", "rate", rlRate, "burst", rlBurst)

	onReject := func(method string) {
		engineMetrics.RateLimited.Inc("method", method)
	}

	// --- 5b. Initialize workflow state store (MySQL preferred) ---
	var stateStore repository.Store
	mysqlDSN := os.Getenv("NEXUSOPS_MYSQL_DSN")
	if mysqlDSN != "" {
		mysqlStore, openErr := repomysql.Open(mysqlDSN)
		if openErr != nil {
			logger.Error("failed to initialize mysql workflow store", "error", openErr)
			os.Exit(1)
		}
		stateStore = mysqlStore
		logger.Info("workflow state store initialized", "backend", "mysql")
	} else {
		stateStore = repoinmemory.New()
		logger.Warn("NEXUSOPS_MYSQL_DSN is not set, using in-memory workflow store (development only)")
	}

	// --- 6. Initialize the engine ---
	eng := engine.NewWithStore(cfg.Orchestrator, registry, logger, stateStore, memStore)

	// --- 6a. Initialize circuit breaker for tool execution ---
	cbMaxFail := cfg.CircuitBreaker.MaxFailures
	if cbMaxFail <= 0 {
		cbMaxFail = 5
	}
	cbTimeout := cfg.CircuitBreaker.Timeout
	if cbTimeout <= 0 {
		cbTimeout = 30 * time.Second
	}
	toolBreaker := circuitbreaker.New(circuitbreaker.Config{
		MaxFailures: cbMaxFail,
		Timeout:     cbTimeout,
		OnStateChange: func(from, to circuitbreaker.State) {
			logger.Warn("circuit breaker state change",
				"from", from.String(),
				"to", to.String(),
			)
			if to == circuitbreaker.Open {
				engineMetrics.CircuitBreakerTrips.Inc("name", "tools")
			}
		},
	})
	eng.SetCircuitBreaker(toolBreaker)
	eng.OnCircuitReject(func() {
		engineMetrics.CircuitBreakerRejections.Inc("name", "tools")
	})
	logger.Info("circuit breaker initialized", "max_failures", cbMaxFail, "timeout", cbTimeout)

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
		grpc.ChainUnaryInterceptor(
			middleware.UnaryRateLimit(limiter, logger, onReject),
			middleware.UnaryRequestID(logger),
		),
		grpc.ChainStreamInterceptor(
			middleware.StreamRateLimit(limiter, logger, onReject),
			middleware.StreamRequestID(logger),
		),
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

	// --- 9a. Start Git Webhook server (optional) ---
	var webhookSrv *httpwebhook.Server
	if cfg.Webhook.Enabled {
		webhookSecret := cfg.Webhook.Secret
		if envSecret := os.Getenv("NEXUSOPS_WEBHOOK_SECRET"); envSecret != "" {
			webhookSecret = envSecret
		}

		webhookSrv, err = httpwebhook.NewServer(eng, logger, httpwebhook.Config{
			Secret:        webhookSecret,
			Path:          cfg.Webhook.Path,
			MaxBodyBytes:  cfg.Webhook.MaxBodyBytes,
			SubmitTimeout: cfg.Webhook.SubmitTimeout,
		})
		if err != nil {
			logger.Error("failed to initialize webhook server", "error", err)
			os.Exit(1)
		}

		go func() {
			if serveErr := webhookSrv.Serve(cfg.Webhook.Port); serveErr != nil {
				logger.Error("webhook server error", "error", serveErr)
				os.Exit(1)
			}
		}()
	}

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
	if webhookSrv != nil {
		_ = webhookSrv.Shutdown(context.Background())
	}
	if stateStore != nil {
		stateStore.Close()
	}
	if memStore != nil {
		memStore.Close()
	}
	logger.Info("nexus-ops server stopped")
}
