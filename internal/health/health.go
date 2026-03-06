// Package health provides HTTP liveness and readiness probes for
// the Nexus-Ops server. It runs on a dedicated port so container
// orchestrators (Docker, Kubernetes) can probe the process without
// interfering with gRPC or WebSocket traffic.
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

// ReadinessChecker is a function that returns nil if the subsystem
// is ready to serve traffic, or an error describing the problem.
type ReadinessChecker func(ctx context.Context) error

// Server exposes /healthz (liveness) and /readyz (readiness) over HTTP.
type Server struct {
	logger  *slog.Logger
	server  *http.Server
	mu      sync.RWMutex
	checks  map[string]ReadinessChecker
}

// New creates a health Server. Register readiness checks with AddCheck
// before calling Serve.
func New(logger *slog.Logger) *Server {
	return &Server{
		logger: logger,
		checks: make(map[string]ReadinessChecker),
	}
}

// AddCheck registers a named readiness checker. Each checker is called
// on every /readyz request; the endpoint returns 503 if any fails.
func (s *Server) AddCheck(name string, fn ReadinessChecker) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.checks[name] = fn
}

// Serve starts the health HTTP server on the given port. Blocks until
// the server is shut down.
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

// Shutdown gracefully stops the health server.
func (s *Server) Shutdown(ctx context.Context) error {
	if s.server != nil {
		return s.server.Shutdown(ctx)
	}
	return nil
}

// HandleLiveness always returns 200 — if the process is alive, it's live.
func (s *Server) HandleLiveness(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]string{"status": "alive"})
}

// HandleReadiness runs all registered checks and returns 200 only if
// every check passes. Otherwise returns 503 with details.
func (s *Server) HandleReadiness(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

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
