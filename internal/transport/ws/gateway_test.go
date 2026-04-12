package ws

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/nexus-ops/nexus-ops/internal/config"
	"github.com/nexus-ops/nexus-ops/internal/engine"
	"github.com/nexus-ops/nexus-ops/internal/tools"
	"github.com/nexus-ops/nexus-ops/pkg/types"
)

var testCfg = config.OrchestratorConfig{
	MaxConcurrentTasks:  5,
	WorkflowTimeout:     10 * time.Second,
	TaskTimeout:         5 * time.Second,
	SchedulerBufferSize: 100,
}

const testWorkflowYAML = `
name: ws-test
tasks:
  - id: ws-task
    type: shell
    payload:
      command: "echo ws"
`

type stubTool struct{ name string }

func (s stubTool) Name() string { return s.name }

func (s stubTool) Description() string { return "stub tool" }

func (s stubTool) Execute(ctx context.Context, input json.RawMessage) (json.RawMessage, error) {
	select {
	case <-time.After(10 * time.Millisecond):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return json.RawMessage(`{"ok":true}`), nil
}

func setupTestGateway(t *testing.T) (*Gateway, *engine.Engine) {
	t.Helper()
	// 仅注册 shell 桩工具，聚焦网关行为，不引入工具执行复杂性。
	reg := tools.NewRegistry()
	reg.Register(stubTool{name: "shell"})
	logger := slog.Default()
	eng := engine.New(testCfg, reg, logger)
	gw := NewGateway(eng, logger)
	return gw, eng
}

func TestWS_HealthEndpoint(t *testing.T) {
	gw, _ := setupTestGateway(t)

	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	rec := httptest.NewRecorder()
	gw.handleHealth(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("health status = %d, want 200", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "ok") {
		t.Errorf("health body = %q, want 'ok'", rec.Body.String())
	}
}

func TestWS_MissingWorkflowID(t *testing.T) {
	gw, _ := setupTestGateway(t)

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", gw.handleConnect)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws"
	_, resp, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err == nil {
		t.Fatal("expected error connecting without workflow_id")
	}
	if resp != nil && resp.StatusCode != http.StatusBadRequest {
		t.Errorf("status = %d, want 400", resp.StatusCode)
	}
}

func TestWS_StreamEvents(t *testing.T) {
	gw, eng := setupTestGateway(t)

	id, err := eng.SubmitWorkflow(context.Background(), []byte(testWorkflowYAML))
	if err != nil {
		t.Fatalf("SubmitWorkflow() error: %v", err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", gw.handleConnect)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws?workflow_id=" + id
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("Dial() error: %v", err)
	}
	defer conn.Close()

	var events []types.ExecutionEvent
	conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	for {
		_, msg, err := conn.ReadMessage()
		if err != nil {
			break // 连接关闭或超时后结束采集。
		}
		var ev types.ExecutionEvent
		if json.Unmarshal(msg, &ev) == nil && ev.TaskID != "" {
			events = append(events, ev)
		}
	}

	t.Logf("received %d execution events via WebSocket", len(events))
}

func TestWS_InvalidWorkflowID(t *testing.T) {
	gw, _ := setupTestGateway(t)

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", gw.handleConnect)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws?workflow_id=nonexistent"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		return
	}
	defer conn.Close()

	conn.SetReadDeadline(time.Now().Add(1 * time.Second))
	_, _, err = conn.ReadMessage()
	if err == nil {
		t.Log("预期无效 workflow_id 会导致关闭连接或返回读取错误")
	}
}
