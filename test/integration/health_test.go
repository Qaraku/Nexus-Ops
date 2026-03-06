package integration

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/nexus-ops/nexus-ops/internal/health"
	"github.com/nexus-ops/nexus-ops/internal/observability"
)

// startHealthServer starts a combined health + metrics server on an
// ephemeral port and returns the base URL and cleanup function.
func startHealthServer(t *testing.T) (string, func()) {
	t.Helper()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	hsrv := health.New(logger)
	metrics := observability.NewEngineMetrics()

	// Pre-record some metrics to verify /metrics output.
	metrics.WorkflowsSubmitted.Inc("status", "ok")
	metrics.WorkflowsSubmitted.Inc("status", "ok")
	metrics.TasksExecuted.Inc("status", "success")
	metrics.WorkflowDuration.Observe(0.42)

	// Build combined mux like cmd/server/main.go does.
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", hsrv.HandleLiveness)
	mux.HandleFunc("/readyz", hsrv.HandleReadiness)
	mux.HandleFunc("/metrics", metrics.Registry.Handler())

	// Start on a random port.
	ready := make(chan int, 1)
	var srv *http.Server
	go func() {
		for p := 19200; p < 19300; p++ {
			srv = &http.Server{
				Addr:    fmt.Sprintf(":%d", p),
				Handler: mux,
			}
			ready <- p
			if err := srv.ListenAndServe(); err != http.ErrServerClosed {
				continue
			}
			return
		}
	}()

	port := <-ready
	time.Sleep(50 * time.Millisecond)

	base := fmt.Sprintf("http://localhost:%d", port)
	return base, func() {
		if srv != nil {
			srv.Close()
		}
	}
}

// =================================================================
// Test: /healthz returns 200 + {"status":"alive"}
// =================================================================

func TestIntegration_HealthzEndpoint(t *testing.T) {
	base, cleanup := startHealthServer(t)
	defer cleanup()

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
		t.Fatalf("decode: %v", err)
	}
	if body["status"] != "alive" {
		t.Fatalf("expected alive, got %q", body["status"])
	}
}

// =================================================================
// Test: /readyz returns 200 when no checks are registered
// =================================================================

func TestIntegration_ReadyzEndpoint(t *testing.T) {
	base, cleanup := startHealthServer(t)
	defer cleanup()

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
		t.Fatalf("decode: %v", err)
	}
	if body["status"] != "ready" {
		t.Fatalf("expected ready, got %q", body["status"])
	}
}

// =================================================================
// Test: /metrics serves Prometheus text format with expected metrics
// =================================================================

func TestIntegration_MetricsEndpoint(t *testing.T) {
	base, cleanup := startHealthServer(t)
	defer cleanup()

	resp, err := http.Get(base + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}

	ct := resp.Header.Get("Content-Type")
	if !strings.Contains(ct, "text/plain") {
		t.Fatalf("expected text/plain content type, got %q", ct)
	}

	bodyBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	body := string(bodyBytes)

	// Verify key metric families are present.
	expected := []string{
		"nexus_workflows_submitted_total",
		"nexus_tasks_executed_total",
		"nexus_workflow_duration_seconds",
		"nexus_tool_invocations_total",
		"nexus_grpc_requests_total",
	}
	for _, m := range expected {
		if !strings.Contains(body, m) {
			t.Errorf("missing metric %q in /metrics output", m)
		}
	}

	// Verify pre-recorded counter values.
	if !strings.Contains(body, `nexus_workflows_submitted_total{status="ok"} 2`) {
		t.Errorf("expected nexus_workflows_submitted_total{status=\"ok\"} 2 in:\n%s", body)
	}
}
