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

// mockServer implements the NexusEngineServer interface for testing.
type mockServer struct {
	pb.UnimplementedNexusEngineServer
	submitResp *pb.SubmitWorkflowResponse
	statusResp *pb.GetWorkflowStatusResponse
	events     []*pb.ExecutionEvent
}

func (m *mockServer) SubmitWorkflow(_ context.Context, req *pb.SubmitWorkflowRequest) (*pb.SubmitWorkflowResponse, error) {
	if m.submitResp != nil {
		return m.submitResp, nil
	}
	return &pb.SubmitWorkflowResponse{
		WorkflowId: "wf-test-123",
		Status:     "PENDING",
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
			{TaskId: "task-2", Status: "COMPLETED"},
		},
	}, nil
}

func (m *mockServer) StreamEvents(req *pb.StreamEventsRequest, stream grpc.ServerStreamingServer[pb.ExecutionEvent]) error {
	for _, ev := range m.events {
		if err := stream.Send(ev); err != nil {
			return err
		}
	}
	return nil
}

// startMockServer starts a gRPC server with the mock handler and returns
// a connected Client and cleanup function.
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
			// Server stopped.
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

func TestStreamEvents(t *testing.T) {
	mock := &mockServer{
		events: []*pb.ExecutionEvent{
			{TaskId: "t1", Step: "start", Content: "task started", TimestampUnix: time.Now().Unix()},
			{TaskId: "t1", Step: "tool", Content: "invoke shell", ToolCall: "shell", TimestampUnix: time.Now().Unix()},
			{TaskId: "t1", Step: "finish", Content: "task finished", TimestampUnix: time.Now().Unix()},
			{TaskId: "t1", Step: "finish", Content: "workflow done", TimestampUnix: time.Now().Unix()},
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

	// Verify event data was properly mapped.
	if received[0].TaskID != "t1" {
		t.Errorf("event[0].TaskID = %q, want 't1'", received[0].TaskID)
	}
	if received[1].ToolCall != "shell" {
		t.Errorf("event[1].ToolCall = %q, want 'shell'", received[1].ToolCall)
	}
}

func TestStreamEvents_ContextCancel(t *testing.T) {
	// Stream that would send many events but we cancel early.
	events := make([]*pb.ExecutionEvent, 100)
	for i := range events {
		events[i] = &pb.ExecutionEvent{
			TaskId:        "task",
			Step:          "tool",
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
	// Should not fail — context cancellation is graceful.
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

	// Close should not panic.
	if err := client.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestClientClose_NilConn(t *testing.T) {
	// Client created from stub (no real connection).
	client := NewClientFromStub(nil)
	if err := client.Close(); err != nil {
		t.Fatalf("Close nil conn: %v", err)
	}
}

// Test that Dial fails on invalid address with timeout.
func TestDial_InvalidAddress(t *testing.T) {
	_, err := Dial("127.0.0.1:1") // Port 1 should be unreachable.
	if err == nil {
		t.Fatal("expected error for invalid address")
	}
}

// Verify the io.EOF import is used - compile check.
var _ = io.EOF
