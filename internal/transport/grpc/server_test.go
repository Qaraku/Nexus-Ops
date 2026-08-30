package grpc

import (
	"context"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	pb "github.com/nexus-ops/nexus-ops/api/proto/v1"
	"github.com/nexus-ops/nexus-ops/internal/config"
	"github.com/nexus-ops/nexus-ops/internal/engine"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

var testCfg = config.OrchestratorConfig{
	MaxConcurrentTasks:  5,
	WorkflowTimeout:     10 * time.Second,
	TaskTimeout:         5 * time.Second,
	SchedulerBufferSize: 100,
}

const testWorkflowYAML = `
name: grpc-test
tasks:
  - id: step1
    script: "echo hello"
`

// startTestServer 在随机端口启动 gRPC 服务，
// 并返回已连接客户端与清理函数。
func startTestServer(t *testing.T) (pb.NexusEngineClient, func()) {
	t.Helper()

	logger := slog.Default()
	eng := engine.New(testCfg, logger)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	srv := grpc.NewServer()
	h := &handler{engine: eng, logger: logger}
	pb.RegisterNexusEngineServer(srv, h)

	go srv.Serve(lis)

	conn, err := grpc.NewClient(
		lis.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}

	client := pb.NewNexusEngineClient(conn)
	cleanup := func() {
		conn.Close()
		srv.GracefulStop()
	}

	return client, cleanup
}

func TestGRPC_SubmitWorkflow(t *testing.T) {
	client, cleanup := startTestServer(t)
	defer cleanup()

	resp, err := client.SubmitWorkflow(context.Background(), &pb.SubmitWorkflowRequest{
		// 测试 YAML 中使用了制表符，提交前统一替换为双空格，避免解析歧义。
		WorkflowYaml: strings.ReplaceAll(testWorkflowYAML, "\t", "  "),
	})
	if err != nil {
		t.Fatalf("SubmitWorkflow() error: %v", err)
	}
	if resp.GetWorkflowId() == "" {
		t.Fatal("expected non-empty workflow ID")
	}
	if resp.GetStatus() != "PENDING" {
		t.Errorf("status = %q, want PENDING", resp.GetStatus())
	}
}

func TestGRPC_SubmitWorkflow_EmptyYAML(t *testing.T) {
	client, cleanup := startTestServer(t)
	defer cleanup()

	_, err := client.SubmitWorkflow(context.Background(), &pb.SubmitWorkflowRequest{
		WorkflowYaml: "",
	})
	if err == nil {
		t.Fatal("expected error for empty YAML")
	}
}

func TestGRPC_SubmitWorkflow_EngineShuttingDown(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	eng := engine.New(testCfg, logger)
	if err := eng.Shutdown(context.Background()); err != nil {
		t.Fatalf("Engine.Shutdown() error: %v", err)
	}

	h := &handler{engine: eng, logger: logger}
	_, err := h.SubmitWorkflow(context.Background(), &pb.SubmitWorkflowRequest{
		WorkflowYaml: strings.ReplaceAll(testWorkflowYAML, "\t", "  "),
	})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("SubmitWorkflow() code = %s, want %s (error=%v)", status.Code(err), codes.Unavailable, err)
	}
}

func TestGRPC_GetWorkflowStatus(t *testing.T) {
	client, cleanup := startTestServer(t)
	defer cleanup()

	// 先提交一个工作流，再读取状态。
	resp, err := client.SubmitWorkflow(context.Background(), &pb.SubmitWorkflowRequest{
		WorkflowYaml: strings.ReplaceAll(testWorkflowYAML, "\t", "  "),
	})
	if err != nil {
		t.Fatalf("SubmitWorkflow() error: %v", err)
	}

	// 稍作等待，给异步执行留出完成时间。
	time.Sleep(100 * time.Millisecond)

	statusResp, err := client.GetWorkflowStatus(context.Background(), &pb.GetWorkflowStatusRequest{
		WorkflowId: resp.GetWorkflowId(),
	})
	if err != nil {
		t.Fatalf("GetWorkflowStatus() error: %v", err)
	}
	if statusResp.GetWorkflowId() != resp.GetWorkflowId() {
		t.Errorf("ID mismatch: %q != %q", statusResp.GetWorkflowId(), resp.GetWorkflowId())
	}
	// 理想情况下此时应已完成；若调度延迟仍可能处于 RUNNING。
	if statusResp.GetStatus() != "SUCCEEDED" {
		t.Logf("status = %q (may still be running)", statusResp.GetStatus())
	}
}

func TestGRPC_GetWorkflowStatus_NotFound(t *testing.T) {
	client, cleanup := startTestServer(t)
	defer cleanup()

	_, err := client.GetWorkflowStatus(context.Background(), &pb.GetWorkflowStatusRequest{
		WorkflowId: "nonexistent",
	})
	if err == nil {
		t.Fatal("expected error for nonexistent workflow")
	}
}

func TestGRPC_AttemptAndAttemptLogQueries(t *testing.T) {
	client, cleanup := startTestServer(t)
	defer cleanup()
	resp, err := client.SubmitWorkflow(context.Background(), &pb.SubmitWorkflowRequest{WorkflowYaml: strings.ReplaceAll(testWorkflowYAML, "\t", "  ")})
	if err != nil {
		t.Fatal(err)
	}
	var statusResp *pb.GetWorkflowStatusResponse
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		statusResp, err = client.GetWorkflowStatus(context.Background(), &pb.GetWorkflowStatusRequest{WorkflowId: resp.GetWorkflowId()})
		if err == nil && statusResp.GetStatus() == "SUCCEEDED" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if statusResp == nil || statusResp.GetStatus() != "SUCCEEDED" || len(statusResp.GetTasks()) != 1 {
		t.Fatalf("workflow status = %+v, %v", statusResp, err)
	}
	task := statusResp.GetTasks()[0]
	if task.GetLastAttemptNumber() != 1 || task.GetMaxAttempts() != 1 || task.GetRetryWaiting() {
		t.Fatalf("task retry view = %+v", task)
	}
	attempts, err := client.ListTaskAttempts(context.Background(), &pb.ListTaskAttemptsRequest{WorkflowId: resp.GetWorkflowId(), TaskId: task.GetTaskId()})
	if err != nil || len(attempts.GetAttempts()) != 1 || attempts.GetAttempts()[0].GetStatus() != "SUCCEEDED" {
		t.Fatalf("attempt response = %+v, %v", attempts, err)
	}
	attemptID := attempts.GetAttempts()[0].GetAttemptId()
	logs, err := client.ListTaskAttemptLogs(context.Background(), &pb.ListTaskAttemptLogsRequest{AttemptId: attemptID, Limit: 2})
	if err != nil || len(logs.GetLogs()) != 2 {
		t.Fatalf("attempt tail logs = %+v, %v", logs, err)
	}
	if logs.GetLogs()[len(logs.GetLogs())-1].GetKind() != "finish" {
		t.Fatalf("default attempt log query should include the latest finish event: %+v", logs.GetLogs())
	}
	if logs.GetNextCursor() == "" {
		t.Fatalf("attempt tail logs should expose an older-page cursor: %+v", logs)
	}

	older, err := client.ListTaskAttemptLogs(context.Background(), &pb.ListTaskAttemptLogsRequest{
		AttemptId: attemptID, Limit: 2, Cursor: logs.GetNextCursor(),
	})
	if err != nil || len(older.GetLogs()) == 0 {
		t.Fatalf("older attempt logs = %+v, %v", older, err)
	}
	if older.GetLogs()[0].GetKind() != "start" {
		t.Fatalf("backward cursor should reach the attempt start: %+v", older.GetLogs())
	}

	head, err := client.ListTaskAttemptLogs(context.Background(), &pb.ListTaskAttemptLogsRequest{
		AttemptId: attemptID, Limit: 2,
		Direction: pb.TaskLogDirection_TASK_LOG_DIRECTION_FORWARD,
	})
	if err != nil || len(head.GetLogs()) != 2 {
		t.Fatalf("attempt head logs = %+v, %v", head, err)
	}
	if head.GetLogs()[0].GetKind() != "start" || head.GetNextCursor() == "" {
		t.Fatalf("forward attempt log query should start at head and expose next cursor: %+v", head)
	}
}

func TestGRPC_ListWorkflows(t *testing.T) {
	client, cleanup := startTestServer(t)
	defer cleanup()

	// 先提交两个工作流，确保 list 有内容。
	for i := 0; i < 2; i++ {
		_, err := client.SubmitWorkflow(context.Background(), &pb.SubmitWorkflowRequest{
			WorkflowYaml: strings.ReplaceAll(testWorkflowYAML, "\t", "  "),
		})
		if err != nil {
			t.Fatalf("SubmitWorkflow() error: %v", err)
		}
	}

	resp, err := client.ListWorkflows(context.Background(), &pb.ListWorkflowsRequest{Limit: 10})
	if err != nil {
		t.Fatalf("ListWorkflows() error: %v", err)
	}
	if len(resp.GetWorkflows()) == 0 {
		t.Fatal("expected non-empty workflow list")
	}

	first := resp.GetWorkflows()[0]
	if first.GetWorkflowId() == "" {
		t.Fatal("expected workflow_id in list entry")
	}
	if first.GetStatus() == "" {
		t.Fatal("expected status in list entry")
	}
}

func TestGRPC_StreamEvents(t *testing.T) {
	client, cleanup := startTestServer(t)
	defer cleanup()

	// 提交工作流。
	resp, err := client.SubmitWorkflow(context.Background(), &pb.SubmitWorkflowRequest{
		WorkflowYaml: strings.ReplaceAll(testWorkflowYAML, "\t", "  "),
	})
	if err != nil {
		t.Fatalf("SubmitWorkflow() error: %v", err)
	}

	// 建立事件流订阅。
	stream, err := client.StreamEvents(context.Background(), &pb.StreamEventsRequest{
		WorkflowId: resp.GetWorkflowId(),
	})
	if err != nil {
		t.Fatalf("StreamEvents() error: %v", err)
	}

	// 持续接收直到流结束。
	var events []*pb.ExecutionEvent
	for {
		ev, err := stream.Recv()
		if err != nil {
			break // 流关闭
		}
		events = append(events, ev)
	}

	if len(events) == 0 {
		t.Log("no events received (workflow may have completed before stream opened)")
		return
	}
	for _, event := range events {
		if event.GetAttemptId() == "" {
			t.Fatalf("stream event %+v has no attempt_id", event)
		}
	}
}
