// Package webhook 提供 Webhook HTTP 服务封装与生命周期管理。
package webhook

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"time"
)

// Server 封装 Webhook HTTP 服务生命周期。
type Server struct {
	handler *Handler
	logger  *slog.Logger
	path    string
	server  *http.Server
}

// NewServer 创建 Webhook 服务。
func NewServer(submitter WorkflowSubmitter, logger *slog.Logger, cfg Config) (*Server, error) {
	if logger == nil {
		logger = slog.Default()
	}
	if cfg.Path == "" {
		cfg.Path = DefaultPath
	}

	h, err := NewHandler(submitter, logger, cfg)
	if err != nil {
		return nil, err
	}

	mux := http.NewServeMux()
	mux.HandleFunc(cfg.Path, h.HandleGitPush)

	httpSrv := &http.Server{
		Handler:      mux,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
	}

	return &Server{
		handler: h,
		logger:  logger,
		path:    cfg.Path,
		server:  httpSrv,
	}, nil
}

// Serve 启动 Webhook HTTP 服务。
func (s *Server) Serve(port int) error {
	s.server.Addr = fmt.Sprintf(":%d", port)
	s.logger.Info("webhook server listening", "port", port, "path", s.path)

	err := s.server.ListenAndServe()
	if err == http.ErrServerClosed {
		return nil
	}
	return err
}

// Shutdown 优雅关闭 Webhook HTTP 服务。
func (s *Server) Shutdown(ctx context.Context) error {
	s.logger.Info("webhook server shutting down")
	return s.server.Shutdown(ctx)
}

// Path 返回当前服务的 Webhook 路由。
func (s *Server) Path() string {
	return s.path
}
