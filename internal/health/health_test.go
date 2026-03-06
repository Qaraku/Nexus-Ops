package health

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"testing"
	"time"
)

// helper: start health server on an ephemeral port and return the base URL.
func startServer(t *testing.T, s *Server) string {
	t.Helper()
	ready := make(chan int, 1)

	go func() {
		for p := 19100; p < 19200; p++ {
			ready <- p
			if err := s.Serve(p); err != nil {
				continue
			}
			return
		}
	}()

	p := <-ready
	time.Sleep(50 * time.Millisecond)
	return fmt.Sprintf("http://localhost:%d", p)
}

func TestLivenessAlwaysOK(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := New(logger)
	base := startServer(t, srv)
	defer srv.Shutdown(context.Background())

	resp, err := http.Get(base + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}

	var body map[string]string
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	if body["status"] != "alive" {
		t.Fatalf("expected status=alive, got %q", body["status"])
	}
}

func TestReadinessAllChecksPass(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := New(logger)
	srv.AddCheck("db", func(ctx context.Context) error { return nil })
	srv.AddCheck("cache", func(ctx context.Context) error { return nil })
	base := startServer(t, srv)
	defer srv.Shutdown(context.Background())

	resp, err := http.Get(base + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}

	var body map[string]string
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	if body["status"] != "ready" {
		t.Fatalf("expected status=ready, got %q", body["status"])
	}
	if body["db"] != "ok" {
		t.Fatalf("expected db=ok, got %q", body["db"])
	}
}

func TestReadinessCheckFails(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := New(logger)
	srv.AddCheck("healthy", func(ctx context.Context) error { return nil })
	srv.AddCheck("broken", func(ctx context.Context) error {
		return errors.New("connection refused")
	})
	base := startServer(t, srv)
	defer srv.Shutdown(context.Background())

	resp, err := http.Get(base + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d", resp.StatusCode)
	}

	var body map[string]string
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	if body["status"] != "not_ready" {
		t.Fatalf("expected status=not_ready, got %q", body["status"])
	}
	if body["broken"] != "connection refused" {
		t.Fatalf("expected broken=connection refused, got %q", body["broken"])
	}
}

func TestReadinessNoChecks(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := New(logger)
	base := startServer(t, srv)
	defer srv.Shutdown(context.Background())

	resp, err := http.Get(base + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 when no checks registered, got %d", resp.StatusCode)
	}
}

func TestShutdown(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := New(logger)
	base := startServer(t, srv)

	// Verify it's running.
	resp, err := http.Get(base + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz before shutdown: %v", err)
	}
	resp.Body.Close()

	// Shutdown.
	if err := srv.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	// Verify it's stopped.
	time.Sleep(50 * time.Millisecond)
	_, err = http.Get(base + "/healthz")
	if err == nil {
		t.Fatal("expected connection error after shutdown")
	}
}
