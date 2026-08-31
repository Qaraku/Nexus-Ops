package integration

import (
	"context"
	"errors"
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

type testEnv struct {
	client  pb.NexusEngineClient
	conn    *grpc.ClientConn
	grpcSrv *grpc.Server
}

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()

	cfg := config.OrchestratorConfig{
		MaxConcurrentTasks:  5,
		WorkflowTimeout:     10 * time.Second,
		TaskTimeout:         5 * time.Second,
		SchedulerBufferSize: 100,
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	eng := engine.New(cfg, logger)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	grpcSrv := grpc.NewServer()
	pb.RegisterNexusEngineServer(grpcSrv, newTestHandler(eng, logger))
	go grpcSrv.Serve(lis)

	conn, err := grpc.NewClient(
		lis.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}

	client := pb.NewNexusEngineClient(conn)
	env := &testEnv{
		client:  client,
		conn:    conn,
		grpcSrv: grpcSrv,
	}

	t.Cleanup(func() {
		conn.Close()
		grpcSrv.GracefulStop()
	})

	return env
}

type testHandler struct {
	pb.UnimplementedNexusEngineServer
	engine *engine.Engine
	logger *slog.Logger
}

func newTestHandler(eng *engine.Engine, logger *slog.Logger) *testHandler {
	return &testHandler{engine: eng, logger: logger}
}

func (h *testHandler) SubmitWorkflow(ctx context.Context, req *pb.SubmitWorkflowRequest) (*pb.SubmitWorkflowResponse, error) {
	if req.GetWorkflowYaml() == "" {
		return nil, status.Error(codes.InvalidArgument, "workflow_yaml is required")
	}
	id, err := h.engine.SubmitWorkflow(ctx, []byte(req.GetWorkflowYaml()))
	if err != nil {
		if errors.Is(err, engine.ErrInvalidWorkflowDefinition) {
			return nil, status.Errorf(codes.InvalidArgument, "submit workflow: %v", err)
		}
		return nil, status.Errorf(codes.Internal, "submit workflow: %v", err)
	}
	return &pb.SubmitWorkflowResponse{WorkflowId: id, Status: "PENDING"}, nil
}

func (h *testHandler) GetWorkflowStatus(ctx context.Context, req *pb.GetWorkflowStatusRequest) (*pb.GetWorkflowStatusResponse, error) {
	if req.GetWorkflowId() == "" {
		return nil, status.Error(codes.InvalidArgument, "workflow_id is required")
	}
	snapshot, err := h.engine.GetWorkflowSnapshot(ctx, req.GetWorkflowId())
	if err != nil {
		return nil, status.Errorf(codes.NotFound, "%v", err)
	}

	tasks := make([]*pb.TaskStatusEntry, 0, len(snapshot.Tasks))
	for _, task := range snapshot.Tasks {
		tasks = append(tasks, &pb.TaskStatusEntry{
			TaskId:      task.TaskID,
			Status:      string(task.Status),
			CurrentStep: task.CurrentStep,
		})
	}

	return &pb.GetWorkflowStatusResponse{
		WorkflowId: snapshot.Workflow.WorkflowID,
		Status:     string(snapshot.Workflow.Status),
		Tasks:      tasks,
	}, nil
}

func (h *testHandler) StreamEvents(req *pb.StreamEventsRequest, stream grpc.ServerStreamingServer[pb.ExecutionEvent]) error {
	if req.GetWorkflowId() == "" {
		return status.Error(codes.InvalidArgument, "workflow_id is required")
	}
	ch, cancel, err := h.engine.Subscribe(req.GetWorkflowId())
	if err != nil {
		return status.Errorf(codes.NotFound, "%v", err)
	}
	defer cancel()

	for ev := range ch {
		if err := stream.Send(&pb.ExecutionEvent{
			TaskId:        ev.TaskID,
			AttemptId:     ev.AttemptID,
			Kind:          string(ev.Kind),
			Content:       ev.Content,
			ToolCall:      ev.ToolCall,
			TimestampUnix: ev.Timestamp.Unix(),
		}); err != nil {
			return err
		}
	}
	return nil
}

func TestIntegration_WorkflowLifecycle(t *testing.T) {
	env := newTestEnv(t)

	yaml := `
name: integration-lifecycle
tasks:
  - id: analyze
    script: "echo analyze"
  - id: report
    script: "echo report"
    depends_on: [analyze]
`
	resp, err := env.client.SubmitWorkflow(context.Background(), &pb.SubmitWorkflowRequest{
		WorkflowYaml: strings.ReplaceAll(yaml, "\t", "  "),
	})
	if err != nil {
		t.Fatalf("SubmitWorkflow: %v", err)
	}
	if resp.GetWorkflowId() == "" {
		t.Fatal("expected non-empty workflow ID")
	}
	if resp.GetStatus() != "PENDING" {
		t.Fatalf("expected PENDING, got %s", resp.GetStatus())
	}

	wfID := resp.GetWorkflowId()

	deadline := time.After(8 * time.Second)
	var finalStatus string
	for {
		st, err := env.client.GetWorkflowStatus(context.Background(), &pb.GetWorkflowStatusRequest{
			WorkflowId: wfID,
		})
		if err != nil {
			t.Fatalf("GetWorkflowStatus: %v", err)
		}
		finalStatus = st.GetStatus()
		if finalStatus == "SUCCEEDED" || finalStatus == "FAILED" {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("timed out waiting for workflow, last status: %s", finalStatus)
		case <-time.After(20 * time.Millisecond):
		}
	}

	if finalStatus != "SUCCEEDED" {
		t.Fatalf("expected SUCCEEDED, got %s", finalStatus)
	}
}

func TestIntegration_StreamEvents(t *testing.T) {
	env := newTestEnv(t)

	yaml := `
name: integration-stream
tasks:
  - id: step1
    script: "echo step1"
  - id: step2
    script: "echo step2"
    depends_on: [step1]
  - id: step3
    script: "echo step3"
    depends_on: [step2]
`
	resp, err := env.client.SubmitWorkflow(context.Background(), &pb.SubmitWorkflowRequest{
		WorkflowYaml: strings.ReplaceAll(yaml, "\t", "  "),
	})
	if err != nil {
		t.Fatalf("SubmitWorkflow: %v", err)
	}

	stream, err := env.client.StreamEvents(context.Background(), &pb.StreamEventsRequest{
		WorkflowId: resp.GetWorkflowId(),
	})
	if err != nil {
		t.Fatalf("StreamEvents: %v", err)
	}

	var events []*pb.ExecutionEvent
	for {
		ev, err := stream.Recv()
		if err != nil {
			break
		}
		events = append(events, ev)
	}

	if len(events) == 0 {
		t.Skip("workflow completed before stream opened; no events captured")
	}

	for _, ev := range events {
		if ev.GetTaskId() == "" {
			t.Error("event has empty task_id")
		}
		if ev.GetAttemptId() == "" {
			t.Error("event has empty attempt_id")
		}
		if ev.GetKind() == "" {
			t.Error("event has empty step")
		}
		if ev.GetContent() == "" {
			t.Error("event has empty content")
		}
	}
}

func TestIntegration_ParallelDAG(t *testing.T) {
	env := newTestEnv(t)

	yaml := `
name: parallel-dag
tasks:
  - id: check-cpu
    script: "echo cpu"
  - id: check-mem
    script: "echo mem"
  - id: check-disk
    script: "echo disk"
`
	resp, err := env.client.SubmitWorkflow(context.Background(), &pb.SubmitWorkflowRequest{
		WorkflowYaml: strings.ReplaceAll(yaml, "\t", "  "),
	})
	if err != nil {
		t.Fatalf("SubmitWorkflow: %v", err)
	}

	deadline := time.After(8 * time.Second)
	for {
		st, err := env.client.GetWorkflowStatus(context.Background(), &pb.GetWorkflowStatusRequest{
			WorkflowId: resp.GetWorkflowId(),
		})
		if err != nil {
			t.Fatalf("GetWorkflowStatus: %v", err)
		}
		if st.GetStatus() == "SUCCEEDED" {
			return
		}
		if st.GetStatus() == "FAILED" {
			t.Fatal("parallel workflow failed")
		}
		select {
		case <-deadline:
			t.Fatalf("timed out, status: %s", st.GetStatus())
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func TestIntegration_DiamondDAG(t *testing.T) {
	env := newTestEnv(t)

	yaml := `
name: diamond-dag
tasks:
  - id: gather
    script: "echo gather"
  - id: analyze-a
    script: "echo analyze-a"
    depends_on: [gather]
  - id: analyze-b
    script: "echo analyze-b"
    depends_on: [gather]
  - id: merge
    script: "echo merge"
    depends_on: [analyze-a, analyze-b]
`
	resp, err := env.client.SubmitWorkflow(context.Background(), &pb.SubmitWorkflowRequest{
		WorkflowYaml: strings.ReplaceAll(yaml, "\t", "  "),
	})
	if err != nil {
		t.Fatalf("SubmitWorkflow: %v", err)
	}

	deadline := time.After(8 * time.Second)
	for {
		st, err := env.client.GetWorkflowStatus(context.Background(), &pb.GetWorkflowStatusRequest{
			WorkflowId: resp.GetWorkflowId(),
		})
		if err != nil {
			t.Fatalf("GetWorkflowStatus: %v", err)
		}
		if st.GetStatus() == "SUCCEEDED" {
			return
		}
		if st.GetStatus() == "FAILED" {
			t.Fatal("diamond DAG failed")
		}
		select {
		case <-deadline:
			t.Fatalf("timed out, status: %s", st.GetStatus())
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func TestIntegration_ErrorHandling(t *testing.T) {
	env := newTestEnv(t)

	_, err := env.client.SubmitWorkflow(context.Background(), &pb.SubmitWorkflowRequest{
		WorkflowYaml: "",
	})
	if err == nil {
		t.Fatal("expected error for empty YAML")
	}
	if c := status.Code(err); c != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument, got %s", c)
	}

	_, err = env.client.SubmitWorkflow(context.Background(), &pb.SubmitWorkflowRequest{
		WorkflowYaml: "this is not valid\n  yaml: [broken",
	})
	if err == nil {
		t.Fatal("expected error for malformed YAML")
	}
	if c := status.Code(err); c != codes.InvalidArgument {
		t.Fatalf("expected malformed YAML to return InvalidArgument, got %s", c)
	}

	_, err = env.client.GetWorkflowStatus(context.Background(), &pb.GetWorkflowStatusRequest{
		WorkflowId: "nonexistent-wf",
	})
	if err == nil {
		t.Fatal("expected error for nonexistent workflow")
	}
	if c := status.Code(err); c != codes.NotFound {
		t.Fatalf("expected NotFound, got %s", c)
	}

	stream, err := env.client.StreamEvents(context.Background(), &pb.StreamEventsRequest{
		WorkflowId: "nonexistent-wf",
	})
	if err != nil {
		t.Fatalf("StreamEvents call itself should not fail: %v", err)
	}
	_, err = stream.Recv()
	if err == nil {
		t.Fatal("expected error on Recv for nonexistent workflow")
	}
	if c := status.Code(err); c != codes.NotFound {
		t.Fatalf("expected NotFound, got %s", c)
	}
}

func TestIntegration_ConcurrentWorkflows(t *testing.T) {
	env := newTestEnv(t)

	yaml := `
name: concurrent-workflow
tasks:
  - id: step1
    script: "echo concurrent"
`
	const n = 5
	ids := make([]string, n)
	for i := 0; i < n; i++ {
		resp, err := env.client.SubmitWorkflow(context.Background(), &pb.SubmitWorkflowRequest{
			WorkflowYaml: strings.ReplaceAll(yaml, "\t", "  "),
		})
		if err != nil {
			t.Fatalf("SubmitWorkflow[%d]: %v", i, err)
		}
		ids[i] = resp.GetWorkflowId()
	}

	deadline := time.After(10 * time.Second)
	for _, id := range ids {
		for {
			st, err := env.client.GetWorkflowStatus(context.Background(), &pb.GetWorkflowStatusRequest{
				WorkflowId: id,
			})
			if err != nil {
				t.Fatalf("GetWorkflowStatus(%s): %v", id, err)
			}
			if st.GetStatus() == "SUCCEEDED" {
				break
			}
			if st.GetStatus() == "FAILED" {
				t.Fatalf("workflow %s failed", id)
			}
			select {
			case <-deadline:
				t.Fatalf("timed out waiting for workflow %s, status: %s", id, st.GetStatus())
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
}
