// Package health 提供健康检查 HTTP 端点。
// 该服务运行在独立端口，便于容器编排系统（Docker/Kubernetes）
// 在不干扰 gRPC 或 WebSocket 流量的前提下做探活与就绪探测。
package health

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"
)

// ReadinessChecker 表示就绪检查函数。
// 返回 nil 表示子系统可对外服务；返回 error 表示未就绪原因。
type ReadinessChecker func(ctx context.Context) error

// Server 对外暴露 /healthz（存活）与 /readyz（就绪）端点。
type Server struct {
	logger *slog.Logger
	server *http.Server
	mu     sync.RWMutex
	checks map[string]ReadinessChecker
}

// New 创建健康检查服务实例。
// 建议在调用 Serve 前通过 AddCheck 注册就绪检查项。
func New(logger *slog.Logger) *Server {
	return &Server{
		logger: logger,
		checks: make(map[string]ReadinessChecker),
	}
}

// AddCheck 注册命名就绪检查器。
// 每次 /readyz 请求都会执行全部检查，任一失败则返回 503。
func (s *Server) AddCheck(name string, fn ReadinessChecker) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.checks[name] = fn
}

// Serve 在指定端口启动健康检查 HTTP 服务。
// 该调用会阻塞，直到服务停止。
func (s *Server) Serve(port int) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.HandleLiveness)
	mux.HandleFunc("/readyz", s.HandleReadiness)

	s.server = &http.Server{
		Addr:         fmt.Sprintf(":%d", port),
		Handler:      mux,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 5 * time.Second,
	}

	s.logger.Info("health server listening", "port", port)
	err := s.server.ListenAndServe()
	if err == http.ErrServerClosed {
		return nil
	}
	return err
}

// Shutdown 优雅停止健康检查服务。
func (s *Server) Shutdown(ctx context.Context) error {
	if s.server != nil {
		return s.server.Shutdown(ctx)
	}
	return nil
}

// HandleLiveness 始终返回 200：进程可响应即视为存活。
func (s *Server) HandleLiveness(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]string{"status": "alive"})
}

// HandleReadiness 执行全部已注册检查项。
// 当且仅当全部通过时返回 200，否则返回 503 并给出失败详情。
func (s *Server) HandleReadiness(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	// 复制检查集合，避免执行检查时长时间持有读锁。
	s.mu.RLock()
	checks := make(map[string]ReadinessChecker, len(s.checks))
	for k, v := range s.checks {
		checks[k] = v
	}
	s.mu.RUnlock()

	result := make(map[string]string, len(checks)+1)
	ready := true

	for name, fn := range checks {
		if err := fn(ctx); err != nil {
			result[name] = err.Error()
			ready = false
		} else {
			result[name] = "ok"
		}
	}

	w.Header().Set("Content-Type", "application/json")
	if ready {
		result["status"] = "ready"
		w.WriteHeader(http.StatusOK)
	} else {
		result["status"] = "not_ready"
		w.WriteHeader(http.StatusServiceUnavailable)
	}
	_ = json.NewEncoder(w).Encode(result)
}
