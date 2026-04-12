// Package main 是 Nexus-Ops 服务端入口。
// 它负责加载配置、组装依赖，并启动 gRPC 控制面、
// WebSocket 网关、健康检查与 Prometheus 指标端点。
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

	// --- 1. 加载配置 ---
	cfg, err := config.Load(*cfgPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "fatal: %v\n", err)
		os.Exit(1)
	}

	// --- 2. 初始化结构化日志 ---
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

	// --- 3. 初始化工具注册表 ---
	registry := tools.NewRegistry()

	if cfg.Tools.Shell.Enabled {
		registry.Register(shell.New(cfg.Tools.Shell.AllowedCommands, cfg.Tools.Shell.Timeout))
	}
	registry.Register(loganalyzer.New(cfg.Tools.Logs.BasePath, cfg.Tools.Logs.MaxLines))
	registry.Register(metrics.New())

	logger.Info("tool registry initialized", "tools", registry.List())

	// --- 4. 初始化记忆存储（可选） ---
	var memStore memory.Store
	if cfg.Memory.Enabled {
		embedder := memory.NewHashEmbedder(cfg.Memory.EmbeddingDim)
		client := memory.NewQdrantClient(cfg.Memory.QdrantAddr, cfg.Memory.CollectionName)
		vs, err := memory.NewVectorStore(embedder, client, logger)
		if err != nil {
			// 向量库不可用时降级为“无记忆模式”，不影响主执行链路。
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

	// --- 5. 初始化可观测性指标 ---
	engineMetrics := observability.NewEngineMetrics()
	logger.Info("observability metrics registered")

	// --- 5a. 初始化限流器 ---
	rlRate := cfg.RateLimit.Rate
	if rlRate <= 0 {
		rlRate = 100 // 默认 100 请求/秒
	}
	rlBurst := cfg.RateLimit.Burst
	if rlBurst <= 0 {
		rlBurst = 200 // 默认突发容量 200
	}
	limiter := ratelimit.New(rlRate, rlBurst)
	logger.Info("rate limiter initialized", "rate", rlRate, "burst", rlBurst)

	onReject := func(method string) {
		engineMetrics.RateLimited.Inc("method", method)
	}

	// --- 5b. 初始化工作流状态存储（生产优先 MySQL） ---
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

	// --- 6. 初始化引擎 ---
	eng := engine.NewWithStore(cfg.Orchestrator, registry, logger, stateStore, memStore)

	// --- 6a. 初始化工具执行熔断器 ---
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

	// --- 7. 启动健康检查服务（存活、就绪、指标） ---
	healthSrv := health.New(logger)

	// 就绪检查：当启用记忆模块时，同时校验 Qdrant 可达性。
	if memStore != nil {
		healthSrv.AddCheck("qdrant", func(ctx context.Context) error {
			// 轻量可达性探测；失败会反映在 /readyz 上。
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

	// --- 8. 启动 gRPC 服务并挂载拦截器链 ---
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

	// --- 9. 启动 WebSocket 网关 ---
	wsGateway := ws.NewGateway(eng, logger)
	go func() {
		if err := wsGateway.Serve(cfg.Server.WSPort); err != nil {
			logger.Error("WebSocket gateway error", "error", err)
			os.Exit(1)
		}
	}()

	// --- 9a. 启动 Git Webhook 服务（可选） ---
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

	// --- 10. 阻塞等待系统信号并执行优雅退出 ---
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()

	logger.Info("shutdown signal received, draining connections...")
	// 按依赖顺序回收资源，避免未完成请求被硬中断。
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
