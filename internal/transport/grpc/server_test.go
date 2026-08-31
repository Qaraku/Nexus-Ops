package grpc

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
	"github.com/nexus-ops/nexus-ops/internal/repository"
	"github.com/nexus-ops/nexus-ops/internal/repository/inmemory"
	"github.com/nexus-ops/nexus-ops/pkg/types"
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

func TestGRPC_SubmitWorkflow_InvalidDefinitions(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	tests := []struct {
		name        string
		yaml        string
		baseDir     string
		wantMessage string
	}{
		{name: "malformed YAML", yaml: "name: broken\ntasks: [", wantMessage: "parse workflow YAML"},
		{name: "invalid working dir", wantMessage: "relative working_dir requires", yaml: `
name: invalid-working-dir
tasks:
  - id: task
    working_dir: ./relative
    script: "true"
`},
		{name: "invalid env", wantMessage: "reserved for execution identity", yaml: `
name: invalid-env
tasks:
  - id: task
    env:
      NEXUSOPS_TASK_ID: override
    script: "true"
`},
		{name: "executor conflict", wantMessage: "image is not supported", yaml: `
name: invalid-executor
tasks:
  - id: task
    executor: local
    image: bash:5.2
    script: "true"
`},
		{name: "invalid retry policy", wantMessage: "retry max_attempts", yaml: `
name: invalid-retry
tasks:
  - id: task
    script: "true"
    retry:
      max_attempts: 0
`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			eng := engine.New(testCfg, logger)
			h := &handler{engine: eng, logger: logger}
			_, err := h.SubmitWorkflow(context.Background(), &pb.SubmitWorkflowRequest{
				WorkflowYaml: tt.yaml, WorkflowBaseDir: tt.baseDir,
			})
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("SubmitWorkflow() code = %s, want %s (error=%v)", status.Code(err), codes.InvalidArgument, err)
			}
			if !strings.Contains(status.Convert(err).Message(), tt.wantMessage) {
				t.Fatalf("SubmitWorkflow() error = %q, want message containing %q", status.Convert(err).Message(), tt.wantMessage)
			}
		})
	}
}

type failingTransactionStore struct {
	repository.Store
}

func (s *failingTransactionStore) RunInTx(context.Context, func(context.Context, repository.TxStore) error) error {
	return errors.New("injected database transaction failure")
}

func TestGRPC_SubmitWorkflow_PersistenceFailureIsInternal(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	eng := engine.NewWithStore(testCfg, logger, &failingTransactionStore{Store: inmemory.New()})
	h := &handler{engine: eng, logger: logger}

	_, err := h.SubmitWorkflow(context.Background(), &pb.SubmitWorkflowRequest{WorkflowYaml: testWorkflowYAML})
	if status.Code(err) != codes.Internal {
		t.Fatalf("SubmitWorkflow() code = %s, want %s (error=%v)", status.Code(err), codes.Internal, err)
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

func TestGRPC_CancelWorkflow(t *testing.T) {
	client, cleanup := startTestServer(t)
	defer cleanup()

	submit, err := client.SubmitWorkflow(context.Background(), &pb.SubmitWorkflowRequest{WorkflowYaml: `
name: grpc-cancel
tasks:
  - id: task
    script: "sleep 30"
`})
	if err != nil {
		t.Fatalf("SubmitWorkflow() error: %v", err)
	}

	cancelled, err := client.CancelWorkflow(context.Background(), &pb.CancelWorkflowRequest{WorkflowId: submit.GetWorkflowId()})
	if err != nil {
		t.Fatalf("CancelWorkflow() error: %v", err)
	}
	if cancelled.GetWorkflowId() != submit.GetWorkflowId() || cancelled.GetStatus() != "CANCELLED" {
		t.Fatalf("CancelWorkflow() = %+v", cancelled)
	}

	deadline := time.Now().Add(3 * time.Second)
	cancelledTask := false
	for time.Now().Before(deadline) {
		response, queryErr := client.GetWorkflowStatus(context.Background(), &pb.GetWorkflowStatusRequest{WorkflowId: submit.GetWorkflowId()})
		if queryErr == nil && response.GetStatus() == "CANCELLED" && len(response.GetTasks()) == 1 && response.GetTasks()[0].GetStatus() == "CANCELLED" {
			cancelledTask = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !cancelledTask {
		t.Fatal("workflow task did not reach CANCELLED after gRPC cancellation")
	}

	second, err := client.CancelWorkflow(context.Background(), &pb.CancelWorkflowRequest{WorkflowId: submit.GetWorkflowId()})
	if err != nil || second.GetStatus() != "CANCELLED" {
		t.Fatalf("second CancelWorkflow() = %+v, %v", second, err)
	}
}

func TestGRPC_CancelWorkflow_TerminalResponseMatchesPersistedStatus(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	for _, workflowStatus := range []types.WorkflowStatus{
		types.WorkflowSucceeded,
		types.WorkflowFailed,
		types.WorkflowCancelled,
	} {
		t.Run(string(workflowStatus), func(t *testing.T) {
			store := inmemory.New()
			eng := engine.NewWithStore(testCfg, logger, store)
			workflowID := "wf-terminal-" + strings.ToLower(string(workflowStatus))
			now := time.Now().UTC()
			if err := store.SaveWorkflow(context.Background(), repository.Workflow{
				WorkflowID: workflowID, Status: workflowStatus, Version: 1,
				SubmittedAt: now, CreatedAt: now, UpdatedAt: now,
			}); err != nil {
				t.Fatalf("SaveWorkflow() error: %v", err)
			}

			response, err := (&handler{engine: eng, logger: logger}).CancelWorkflow(context.Background(), &pb.CancelWorkflowRequest{WorkflowId: workflowID})
			if err != nil {
				t.Fatalf("CancelWorkflow() error: %v", err)
			}
			if response.GetStatus() != string(workflowStatus) {
				t.Fatalf("CancelWorkflow() status = %s, want %s", response.GetStatus(), workflowStatus)
			}
			persisted, err := store.GetWorkflow(context.Background(), workflowID)
			if err != nil || persisted.Status != workflowStatus {
				t.Fatalf("persisted workflow = %+v, %v; want status %s", persisted, err, workflowStatus)
			}
		})
	}
}

type failingCancelTaskQueryStore struct {
	repository.Store
	remaining int
}

func (s *failingCancelTaskQueryStore) GetWorkflowTasks(ctx context.Context, workflowID string) ([]repository.WorkflowTask, error) {
	if s.remaining > 0 {
		s.remaining--
		return nil, errors.New("injected post-cancel task query failure")
	}
	return s.Store.GetWorkflowTasks(ctx, workflowID)
}

func TestGRPC_CancelWorkflow_PostTransitionFailureRemainsConvergent(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	base := inmemory.New()
	store := &failingCancelTaskQueryStore{Store: base}
	eng := engine.NewWithStore(testCfg, logger, store)
	now := time.Now().UTC()
	if err := base.SaveWorkflow(context.Background(), repository.Workflow{
		WorkflowID: "wf-post-transition", Status: types.WorkflowRunning, Version: 1,
		SubmittedAt: now, CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatalf("SaveWorkflow() error: %v", err)
	}
	if err := base.UpsertTask(context.Background(), repository.WorkflowTask{
		WorkflowID: "wf-post-transition", TaskID: "pending", Status: types.TaskPending, Version: 1,
		CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatalf("UpsertTask() error: %v", err)
	}
	store.remaining = 1
	h := &handler{engine: eng, logger: logger}

	_, err := h.CancelWorkflow(context.Background(), &pb.CancelWorkflowRequest{WorkflowId: "wf-post-transition"})
	if status.Code(err) != codes.Internal {
		t.Fatalf("first CancelWorkflow() code = %s, want %s (error=%v)", status.Code(err), codes.Internal, err)
	}
	first, err := base.GetWorkflowSnapshot(context.Background(), "wf-post-transition")
	if err != nil || first.Workflow.Status != types.WorkflowCancelled || len(first.Tasks) != 1 || first.Tasks[0].Status != types.TaskPending {
		t.Fatalf("snapshot after injected failure = %+v, %v", first, err)
	}

	response, err := h.CancelWorkflow(context.Background(), &pb.CancelWorkflowRequest{WorkflowId: "wf-post-transition"})
	if err != nil || response.GetStatus() != string(types.WorkflowCancelled) {
		t.Fatalf("second CancelWorkflow() = %+v, %v", response, err)
	}
	second, err := base.GetWorkflowSnapshot(context.Background(), "wf-post-transition")
	if err != nil || len(second.Tasks) != 1 || second.Tasks[0].Status != types.TaskCancelled {
		t.Fatalf("snapshot after convergence = %+v, %v", second, err)
	}
}

func TestGRPC_CancelWorkflow_NotFound(t *testing.T) {
	client, cleanup := startTestServer(t)
	defer cleanup()

	_, err := client.CancelWorkflow(context.Background(), &pb.CancelWorkflowRequest{WorkflowId: "missing"})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("CancelWorkflow() code = %s, want %s (error=%v)", status.Code(err), codes.NotFound, err)
	}
}

type failingWorkflowLookupStore struct {
	repository.Store
}

func (s *failingWorkflowLookupStore) GetWorkflow(context.Context, string) (repository.Workflow, error) {
	return repository.Workflow{}, errors.New("injected database lookup failure")
}

func TestGRPC_CancelWorkflow_DatabaseFailureIsInternal(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	eng := engine.NewWithStore(testCfg, logger, &failingWorkflowLookupStore{Store: inmemory.New()})
	h := &handler{engine: eng, logger: logger}

	_, err := h.CancelWorkflow(context.Background(), &pb.CancelWorkflowRequest{WorkflowId: "wf-database-error"})
	if status.Code(err) != codes.Internal {
		t.Fatalf("CancelWorkflow() code = %s, want %s (error=%v)", status.Code(err), codes.Internal, err)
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
