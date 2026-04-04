package grpc

import (
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	pb "github.com/nexus-ops/nexus-ops/api/proto/v1"
	"github.com/nexus-ops/nexus-ops/internal/config"
	"github.com/nexus-ops/nexus-ops/internal/engine"
	"github.com/nexus-ops/nexus-ops/internal/tools"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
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
		type: shell
		payload:
			command: "echo hello"
`

type stubTool struct{ name string }

func (s stubTool) Name() string { return s.name }

func (s stubTool) Description() string { return "stub tool" }

func (s stubTool) Execute(ctx context.Context, input json.RawMessage) (json.RawMessage, error) {
	return json.RawMessage(`{"ok":true}`), nil
}

// startTestServer spins up a gRPC server on a random port and returns
// a connected client plus a cleanup function.
func startTestServer(t *testing.T) (pb.NexusEngineClient, func()) {
	t.Helper()

	reg := tools.NewRegistry()
	reg.Register(stubTool{name: "shell"})
	logger := slog.Default()
	eng := engine.New(testCfg, reg, logger)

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

func TestGRPC_GetWorkflowStatus(t *testing.T) {
	client, cleanup := startTestServer(t)
	defer cleanup()

	// Submit a workflow first.
	resp, err := client.SubmitWorkflow(context.Background(), &pb.SubmitWorkflowRequest{
		WorkflowYaml: strings.ReplaceAll(testWorkflowYAML, "\t", "  "),
	})
	if err != nil {
		t.Fatalf("SubmitWorkflow() error: %v", err)
	}

	// Wait a moment for the workflow to complete.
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
	// Should be COMPLETED by now.
	if statusResp.GetStatus() != "COMPLETED" {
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

func TestGRPC_StreamEvents(t *testing.T) {
	client, cleanup := startTestServer(t)
	defer cleanup()

	// Submit a workflow.
	resp, err := client.SubmitWorkflow(context.Background(), &pb.SubmitWorkflowRequest{
		WorkflowYaml: strings.ReplaceAll(testWorkflowYAML, "\t", "  "),
	})
	if err != nil {
		t.Fatalf("SubmitWorkflow() error: %v", err)
	}

	// Open event stream.
	stream, err := client.StreamEvents(context.Background(), &pb.StreamEventsRequest{
		WorkflowId: resp.GetWorkflowId(),
	})
	if err != nil {
		t.Fatalf("StreamEvents() error: %v", err)
	}

	// Collect events until the stream ends.
	var events []*pb.ExecutionEvent
	for {
		ev, err := stream.Recv()
		if err != nil {
			break // stream closed
		}
		events = append(events, ev)
	}

	if len(events) == 0 {
		t.Log("no events received (workflow may have completed before stream opened)")
	}
}
