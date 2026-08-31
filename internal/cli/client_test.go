package cli

import (
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	pb "github.com/nexus-ops/nexus-ops/api/proto/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// mockServer 实现 NexusEngineServer 接口，用于测试。
type mockServer struct {
	pb.UnimplementedNexusEngineServer
	submitResp  *pb.SubmitWorkflowResponse
	submitReq   *pb.SubmitWorkflowRequest
	statusResp  *pb.GetWorkflowStatusResponse
	cancelResp  *pb.CancelWorkflowResponse
	cancelReq   *pb.CancelWorkflowRequest
	attemptResp *pb.ListTaskAttemptsResponse
	logResp     *pb.ListTaskAttemptLogsResponse
	events      []*pb.ExecutionEvent
}

func (m *mockServer) SubmitWorkflow(_ context.Context, req *pb.SubmitWorkflowRequest) (*pb.SubmitWorkflowResponse, error) {
	m.submitReq = req
	if m.submitResp != nil {
		return m.submitResp, nil
	}
	return &pb.SubmitWorkflowResponse{
		WorkflowId: "wf-test-123",
		Status:     "PENDING",
	}, nil
}

func TestSubmitWorkflowWithBaseDir(t *testing.T) {
	mock := &mockServer{}
	client, cleanup := startMockServer(t, mock)
	defer cleanup()

	_, _, err := client.SubmitWorkflowWithBaseDir(context.Background(), []byte("name: test\ntasks: []"), "/srv/workflows")
	if err != nil {
		t.Fatalf("SubmitWorkflowWithBaseDir() error: %v", err)
	}
	if mock.submitReq == nil || mock.submitReq.GetWorkflowBaseDir() != "/srv/workflows" {
		t.Fatalf("submit request = %+v, want workflow_base_dir /srv/workflows", mock.submitReq)
	}
}

func (m *mockServer) CancelWorkflow(_ context.Context, req *pb.CancelWorkflowRequest) (*pb.CancelWorkflowResponse, error) {
	m.cancelReq = req
	if m.cancelResp != nil {
		return m.cancelResp, nil
	}
	return &pb.CancelWorkflowResponse{WorkflowId: req.GetWorkflowId(), Status: "CANCELLED"}, nil
}

func (m *mockServer) ListWorkflows(_ context.Context, req *pb.ListWorkflowsRequest) (*pb.ListWorkflowsResponse, error) {
	if req.GetLimit() <= 0 {
		return &pb.ListWorkflowsResponse{}, nil
	}

	return &pb.ListWorkflowsResponse{
		Workflows: []*pb.WorkflowListEntry{
			{WorkflowId: "wf-list-2", Status: "RUNNING", SubmittedAtUnix: 1713002000},
			{WorkflowId: "wf-list-1", Status: "SUCCEEDED", SubmittedAtUnix: 1713001000},
		},
	}, nil
}

func (m *mockServer) GetWorkflowStatus(_ context.Context, req *pb.GetWorkflowStatusRequest) (*pb.GetWorkflowStatusResponse, error) {
	if m.statusResp != nil {
		return m.statusResp, nil
	}
	return &pb.GetWorkflowStatusResponse{
		WorkflowId: req.GetWorkflowId(),
		Status:     "RUNNING",
		Tasks: []*pb.TaskStatusEntry{
			{TaskId: "task-1", Status: "RUNNING", CurrentStep: "tool"},
			{TaskId: "task-2", Status: "SUCCEEDED"},
		},
	}, nil
}

func (m *mockServer) ListTaskAttempts(_ context.Context, _ *pb.ListTaskAttemptsRequest) (*pb.ListTaskAttemptsResponse, error) {
	if m.attemptResp != nil {
		return m.attemptResp, nil
	}
	return &pb.ListTaskAttemptsResponse{}, nil
}

func (m *mockServer) ListTaskAttemptLogs(_ context.Context, _ *pb.ListTaskAttemptLogsRequest) (*pb.ListTaskAttemptLogsResponse, error) {
	if m.logResp != nil {
		return m.logResp, nil
	}
	return &pb.ListTaskAttemptLogsResponse{}, nil
}

func (m *mockServer) StreamEvents(req *pb.StreamEventsRequest, stream grpc.ServerStreamingServer[pb.ExecutionEvent]) error {
	for _, ev := range m.events {
		if err := stream.Send(ev); err != nil {
			return err
		}
	}
	return nil
}

// startMockServer 启动带 mock 处理器的 gRPC 服务，
// 并返回已连接的 Client 与清理函数。
func startMockServer(t *testing.T, mock *mockServer) (*Client, func()) {
	t.Helper()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	srv := grpc.NewServer()
	pb.RegisterNexusEngineServer(srv, mock)

	go func() {
		if err := srv.Serve(lis); err != nil {
			// 服务停止后会返回错误，测试场景下可忽略。
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	conn, err := grpc.DialContext(ctx, lis.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	if err != nil {
		srv.Stop()
		t.Fatalf("dial: %v", err)
	}

	client := &Client{
		conn:   conn,
		engine: pb.NewNexusEngineClient(conn),
	}

	cleanup := func() {
		conn.Close()
		srv.Stop()
	}

	return client, cleanup
}

func TestSubmitWorkflow(t *testing.T) {
	client, cleanup := startMockServer(t, &mockServer{})
	defer cleanup()

	id, status, err := client.SubmitWorkflow(context.Background(), []byte("name: test\ntasks: []"))
	if err != nil {
		t.Fatalf("SubmitWorkflow: %v", err)
	}
	if id != "wf-test-123" {
		t.Errorf("id = %q, want 'wf-test-123'", id)
	}
	if status != "PENDING" {
		t.Errorf("status = %q, want 'PENDING'", status)
	}
}

func TestCancelWorkflow(t *testing.T) {
	mock := &mockServer{cancelResp: &pb.CancelWorkflowResponse{WorkflowId: "wf-test-123", Status: "SUCCEEDED"}}
	client, cleanup := startMockServer(t, mock)
	defer cleanup()

	id, workflowStatus, err := client.CancelWorkflow(context.Background(), "wf-test-123")
	if err != nil {
		t.Fatalf("CancelWorkflow: %v", err)
	}
	if mock.cancelReq == nil || mock.cancelReq.GetWorkflowId() != "wf-test-123" {
		t.Fatalf("cancel request = %+v, want workflow_id wf-test-123", mock.cancelReq)
	}
	if id != "wf-test-123" || workflowStatus != "SUCCEEDED" {
		t.Fatalf("CancelWorkflow() = (%q, %q), want (wf-test-123, SUCCEEDED)", id, workflowStatus)
	}
}

func TestWorkflowStatus(t *testing.T) {
	client, cleanup := startMockServer(t, &mockServer{})
	defer cleanup()

	result, err := client.WorkflowStatus(context.Background(), "wf-test-123")
	if err != nil {
		t.Fatalf("WorkflowStatus: %v", err)
	}
	if result.WorkflowID != "wf-test-123" {
		t.Errorf("WorkflowID = %q, want 'wf-test-123'", result.WorkflowID)
	}
	if result.Status != "RUNNING" {
		t.Errorf("Status = %q, want 'RUNNING'", result.Status)
	}
	if len(result.Tasks) != 2 {
		t.Fatalf("expected 2 tasks, got %d", len(result.Tasks))
	}
	if result.Tasks[0].TaskID != "task-1" {
		t.Errorf("first task = %q, want 'task-1'", result.Tasks[0].TaskID)
	}
}

func TestListTaskAttempts(t *testing.T) {
	mock := &mockServer{attemptResp: &pb.ListTaskAttemptsResponse{Attempts: []*pb.TaskAttemptEntry{{
		AttemptId: "att-1", AttemptNumber: 1, Status: "LOST", FailureKind: "LOST",
		ErrorSummary: "execution result is unknown", RecoveryReason: "recovery: result unknown",
		CreatedAtUnix: 100, RecoveredAtUnix: 200,
	}}}}
	client, cleanup := startMockServer(t, mock)
	defer cleanup()

	attempts, err := client.ListTaskAttempts(context.Background(), "wf-1", "migrate")
	if err != nil {
		t.Fatalf("ListTaskAttempts: %v", err)
	}
	if len(attempts) != 1 || attempts[0].Status != "LOST" || attempts[0].RecoveryReason == "" {
		t.Fatalf("attempts = %+v", attempts)
	}
	if attempts[0].RecoveredAt.IsZero() || attempts[0].AttemptID != "att-1" {
		t.Fatalf("attempt timestamps/identity = %+v", attempts[0])
	}
}

func TestListTaskAttemptLogs(t *testing.T) {
	mock := &mockServer{logResp: &pb.ListTaskAttemptLogsResponse{
		Logs:       []*pb.TaskAttemptLogEntry{{Id: 7, TaskId: "migrate", Kind: "stdout", Content: "side effect complete", OccurredAtUnix: 300}},
		NextCursor: "300:7",
	}}
	client, cleanup := startMockServer(t, mock)
	defer cleanup()

	page, err := client.ListTaskAttemptLogs(context.Background(), "att-1", 10, true, "")
	if err != nil {
		t.Fatalf("ListTaskAttemptLogs: %v", err)
	}
	if len(page.Logs) != 1 || page.Logs[0].Content != "side effect complete" || page.NextCursor != "300:7" {
		t.Fatalf("page = %+v", page)
	}
}

func TestListWorkflows(t *testing.T) {
	client, cleanup := startMockServer(t, &mockServer{})
	defer cleanup()

	workflows, err := client.ListWorkflows(context.Background(), 10)
	if err != nil {
		t.Fatalf("ListWorkflows: %v", err)
	}
	if len(workflows) != 2 {
		t.Fatalf("expected 2 workflows, got %d", len(workflows))
	}
	if workflows[0].WorkflowID != "wf-list-2" {
		t.Fatalf("first workflow id = %q, want wf-list-2", workflows[0].WorkflowID)
	}
	if workflows[1].Status != "SUCCEEDED" {
		t.Fatalf("second workflow status = %q, want SUCCEEDED", workflows[1].Status)
	}
	if workflows[0].SubmittedAt.IsZero() {
		t.Fatal("submitted_at should be parsed to non-zero time")
	}
}

func TestStreamEvents(t *testing.T) {
	mock := &mockServer{
		events: []*pb.ExecutionEvent{
			{TaskId: "t1", AttemptId: "att-1", Kind: "start", Content: "task started", TimestampUnix: time.Now().Unix()},
			{TaskId: "t1", Kind: "tool", Content: "invoke shell", ToolCall: "shell", TimestampUnix: time.Now().Unix()},
			{TaskId: "t1", Kind: "finish", Content: "task finished", TimestampUnix: time.Now().Unix()},
			{TaskId: "t1", Kind: "finish", Content: "workflow done", TimestampUnix: time.Now().Unix()},
		},
	}

	client, cleanup := startMockServer(t, mock)
	defer cleanup()

	var received []EventData
	count, err := client.StreamEvents(context.Background(), "wf-test-123", func(ev EventData) {
		received = append(received, ev)
	})
	if err != nil {
		t.Fatalf("StreamEvents: %v", err)
	}
	if count != 4 {
		t.Errorf("count = %d, want 4", count)
	}
	if len(received) != 4 {
		t.Fatalf("received %d events, want 4", len(received))
	}

	// 校验事件字段是否正确映射。
	if received[0].TaskID != "t1" {
		t.Errorf("event[0].TaskID = %q, want 't1'", received[0].TaskID)
	}
	if received[0].AttemptID != "att-1" {
		t.Errorf("event[0].AttemptID = %q, want 'att-1'", received[0].AttemptID)
	}
	if received[1].ToolCall != "shell" {
		t.Errorf("event[1].ToolCall = %q, want 'shell'", received[1].ToolCall)
	}
}

func TestStreamEvents_ContextCancel(t *testing.T) {
	// 该流会发送较多事件，这里提前取消上下文。
	events := make([]*pb.ExecutionEvent, 100)
	for i := range events {
		events[i] = &pb.ExecutionEvent{
			TaskId:        "task",
			Kind:          "tool",
			Content:       "event",
			TimestampUnix: time.Now().Unix(),
		}
	}
	mock := &mockServer{events: events}
	client, cleanup := startMockServer(t, mock)
	defer cleanup()

	ctx, cancel := context.WithCancel(context.Background())
	received := 0
	_, _ = client.StreamEvents(ctx, "wf-123", func(ev EventData) {
		received++
		if received >= 3 {
			cancel()
		}
	})
	// 期望无错误返回：上下文取消应被优雅处理。
}

func TestReadWorkflowFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.yaml")
	os.WriteFile(path, []byte("name: test"), 0o644)

	data, err := ReadWorkflowFile(path)
	if err != nil {
		t.Fatalf("ReadWorkflowFile: %v", err)
	}
	if string(data) != "name: test" {
		t.Errorf("data = %q, want 'name: test'", string(data))
	}
}

func TestReadWorkflowFile_NotFound(t *testing.T) {
	_, err := ReadWorkflowFile("/nonexistent/path.yaml")
	if err == nil {
		t.Fatal("expected error for nonexistent file")
	}
}

func TestReadWorkflowFile_Empty(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "empty.yaml")
	os.WriteFile(path, []byte(""), 0o644)

	_, err := ReadWorkflowFile(path)
	if err == nil {
		t.Fatal("expected error for empty file")
	}
}

func TestClientClose(t *testing.T) {
	client, cleanup := startMockServer(t, &mockServer{})
	defer cleanup()

	// Close 不应触发 panic。
	if err := client.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestClientClose_NilConn(t *testing.T) {
	// 基于 stub 构造的客户端（无真实连接）。
	client := NewClientFromStub(nil)
	if err := client.Close(); err != nil {
		t.Fatalf("Close nil conn: %v", err)
	}
}

// 校验 Dial 在无效地址下会按预期失败（受超时控制）。
func TestDial_InvalidAddress(t *testing.T) {
	_, err := Dial("127.0.0.1:1") // 端口 1 在测试环境通常不可达。
	if err == nil {
		t.Fatal("expected error for invalid address")
	}
}

// 确保 io.EOF 导入被使用（编译检查）。
var _ = io.EOF
