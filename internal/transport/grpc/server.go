// Package grpc 提供 Nexus-Ops 的 gRPC 控制面服务。
// 它暴露工作流提交、状态查询与执行事件流式订阅接口。
package grpc

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"time"

	pb "github.com/nexus-ops/nexus-ops/api/proto/v1"
	"github.com/nexus-ops/nexus-ops/internal/engine"
	"github.com/nexus-ops/nexus-ops/internal/observability"
	"github.com/nexus-ops/nexus-ops/internal/repository"
	"github.com/nexus-ops/nexus-ops/pkg/types"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Server 封装 gRPC 服务实例与业务引擎。
type Server struct {
	grpcServer *grpc.Server
	engine     *engine.Engine
	logger     *slog.Logger
	metrics    *observability.EngineMetrics
}

// handler 实现 protobuf 生成的 NexusEngineServer 接口。
type handler struct {
	pb.UnimplementedNexusEngineServer
	engine  *engine.Engine
	logger  *slog.Logger
	metrics *observability.EngineMetrics
}

// NewServer 创建并装配 gRPC 服务。
// 可选的 grpc.ServerOption（如拦截器）会透传到底层构造函数。
func NewServer(eng *engine.Engine, logger *slog.Logger, opts ...grpc.ServerOption) *Server {
	return NewServerWithMetrics(eng, logger, nil, opts...)
}

// NewServerWithMetrics 创建并装配可观测增强版 gRPC 服务。
func NewServerWithMetrics(eng *engine.Engine, logger *slog.Logger, metrics *observability.EngineMetrics, opts ...grpc.ServerOption) *Server {
	srv := grpc.NewServer(opts...)
	h := &handler{engine: eng, logger: logger, metrics: metrics}
	pb.RegisterNexusEngineServer(srv, h)

	return &Server{
		grpcServer: srv,
		engine:     eng,
		logger:     logger,
		metrics:    metrics,
	}
}

// Serve 在指定端口启动 gRPC 服务。
// 该调用会阻塞，直到服务被停止；可通过 GracefulStop 优雅退出。
func (s *Server) Serve(port int) error {
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	if err != nil {
		return fmt.Errorf("grpc: listen on port %d: %w", port, err)
	}
	s.logger.Info("gRPC server listening", "port", port)
	return s.grpcServer.Serve(lis)
}

// GracefulStop 优雅停止 gRPC 服务。
func (s *Server) GracefulStop() {
	s.logger.Info("gRPC server shutting down")
	s.grpcServer.GracefulStop()
}

// --- RPC 实现 ---

// SubmitWorkflow 接收工作流 YAML 并触发执行。
func (h *handler) SubmitWorkflow(ctx context.Context, req *pb.SubmitWorkflowRequest) (*pb.SubmitWorkflowResponse, error) {
	h.incGRPC("SubmitWorkflow")
	if req.GetWorkflowYaml() == "" {
		return nil, status.Error(codes.InvalidArgument, "workflow_yaml is required")
	}

	id, err := h.engine.SubmitWorkflowWithBaseDir(ctx, []byte(req.GetWorkflowYaml()), req.GetWorkflowBaseDir())
	if err != nil {
		h.logger.Error("SubmitWorkflow failed", "error", err)
		switch {
		case errors.Is(err, engine.ErrShuttingDown):
			return nil, status.Error(codes.Unavailable, "workflow engine is shutting down")
		case errors.Is(err, engine.ErrInvalidWorkflowDefinition):
			return nil, status.Errorf(codes.InvalidArgument, "submit workflow: %v", err)
		default:
			return nil, status.Errorf(codes.Internal, "submit workflow: %v", err)
		}
	}

	h.logger.Info("SubmitWorkflow", "workflow_id", id)
	return &pb.SubmitWorkflowResponse{
		WorkflowId: id,
		Status:     string(types.WorkflowPending),
	}, nil
}

// ListWorkflows 返回最近的工作流列表。
func (h *handler) ListWorkflows(ctx context.Context, req *pb.ListWorkflowsRequest) (*pb.ListWorkflowsResponse, error) {
	h.incGRPC("ListWorkflows")
	limit := int(req.GetLimit())
	workflows, err := h.engine.ListWorkflows(ctx, limit)
	if err != nil {
		h.logger.Error("ListWorkflows failed", "error", err)
		return nil, status.Errorf(codes.Internal, "list workflows: %v", err)
	}

	entries := make([]*pb.WorkflowListEntry, 0, len(workflows))
	for _, workflow := range workflows {
		entries = append(entries, &pb.WorkflowListEntry{
			WorkflowId:      workflow.WorkflowID,
			Status:          string(workflow.Status),
			SubmittedAtUnix: workflow.SubmittedAt.Unix(),
		})
	}

	return &pb.ListWorkflowsResponse{Workflows: entries}, nil
}

// GetWorkflowStatus 返回指定工作流的最新状态快照。
func (h *handler) GetWorkflowStatus(ctx context.Context, req *pb.GetWorkflowStatusRequest) (*pb.GetWorkflowStatusResponse, error) {
	h.incGRPC("GetWorkflowStatus")
	if req.GetWorkflowId() == "" {
		return nil, status.Error(codes.InvalidArgument, "workflow_id is required")
	}

	snapshot, err := h.engine.GetWorkflowSnapshot(ctx, req.GetWorkflowId())
	if err != nil {
		return nil, status.Errorf(codes.NotFound, "%v", err)
	}
	definition, err := h.engine.GetWorkflowDefinition(ctx, req.GetWorkflowId())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get workflow definition: %v", err)
	}
	maxAttempts := make(map[string]uint32, len(definition.Tasks))
	for _, definitionTask := range definition.Tasks {
		max := uint32(1)
		if definitionTask.Retry != nil {
			max = definitionTask.Retry.MaxAttempts
		}
		maxAttempts[definitionTask.TaskID] = max
	}

	tasks := make([]*pb.TaskStatusEntry, 0, len(snapshot.Tasks))
	for _, task := range snapshot.Tasks {
		attempts, err := h.engine.ListTaskAttempts(ctx, req.GetWorkflowId(), task.TaskID)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "list task attempts: %v", err)
		}
		lastAttempt := uint32(0)
		if len(attempts) > 0 {
			lastAttempt = attempts[len(attempts)-1].AttemptNumber
		}
		nextRunAt := int64(0)
		if task.NextRunAt != nil {
			nextRunAt = task.NextRunAt.Unix()
		}
		tasks = append(tasks, &pb.TaskStatusEntry{
			TaskId:            task.TaskID,
			Status:            string(task.Status),
			CurrentStep:       task.CurrentStep,
			Output:            task.Output,
			Error:             task.Error,
			LastAttemptNumber: lastAttempt,
			MaxAttempts:       maxAttempts[task.TaskID],
			RetryWaiting:      task.Status == types.TaskWaitingRetry,
			NextRunAtUnix:     nextRunAt,
			RetryFailureKind:  string(task.RetryFailureKind),
			RetryDelayMillis:  task.RetryDelay.Milliseconds(),
		})
	}

	return &pb.GetWorkflowStatusResponse{
		WorkflowId: snapshot.Workflow.WorkflowID,
		Status:     string(snapshot.Workflow.Status),
		Tasks:      tasks,
	}, nil
}

// CancelWorkflow propagates an explicit user cancellation into both active
// executors and durable WAITING_RETRY plans.
func (h *handler) CancelWorkflow(ctx context.Context, req *pb.CancelWorkflowRequest) (*pb.CancelWorkflowResponse, error) {
	h.incGRPC("CancelWorkflow")
	if req.GetWorkflowId() == "" {
		return nil, status.Error(codes.InvalidArgument, "workflow_id is required")
	}
	workflowStatus, err := h.engine.CancelWorkflow(ctx, req.GetWorkflowId())
	if err != nil {
		if errors.Is(err, repository.ErrWorkflowNotFound) {
			return nil, status.Errorf(codes.NotFound, "%v", err)
		}
		h.logger.Error("CancelWorkflow failed", "workflow_id", req.GetWorkflowId(), "error", err)
		return nil, status.Errorf(codes.Internal, "cancel workflow: %v", err)
	}
	return &pb.CancelWorkflowResponse{WorkflowId: req.GetWorkflowId(), Status: string(workflowStatus)}, nil
}

// ListTaskAttempts exposes immutable per-execution outcomes; it never returns
// the mutable task snapshot as a substitute for attempt history.
func (h *handler) ListTaskAttempts(ctx context.Context, req *pb.ListTaskAttemptsRequest) (*pb.ListTaskAttemptsResponse, error) {
	h.incGRPC("ListTaskAttempts")
	if req.GetWorkflowId() == "" || req.GetTaskId() == "" {
		return nil, status.Error(codes.InvalidArgument, "workflow_id and task_id are required")
	}
	attempts, err := h.engine.ListTaskAttempts(ctx, req.GetWorkflowId(), req.GetTaskId())
	if err != nil {
		return nil, status.Errorf(codes.NotFound, "%v", err)
	}
	entries := make([]*pb.TaskAttemptEntry, 0, len(attempts))
	for _, attempt := range attempts {
		entry := &pb.TaskAttemptEntry{
			AttemptId: attempt.AttemptID, AttemptNumber: attempt.AttemptNumber,
			Status: string(attempt.Status), FailureKind: string(attempt.FailureKind),
			ErrorSummary: attempt.ErrorSummary, Output: attempt.Output, ExitSignal: attempt.ExitSignal,
			CreatedAtUnix: attempt.CreatedAt.Unix(),
		}
		if attempt.ExitCode != nil {
			entry.HasExitCode = true
			entry.ExitCode = int32(*attempt.ExitCode)
		}
		if attempt.StartedAt != nil {
			entry.StartedAtUnix = attempt.StartedAt.Unix()
		}
		if attempt.FinishedAt != nil {
			entry.FinishedAtUnix = attempt.FinishedAt.Unix()
		}
		if attempt.RecoveredAt != nil {
			entry.RecoveredAtUnix = attempt.RecoveredAt.Unix()
		}
		entry.RecoveryReason = attempt.RecoveryReason
		entries = append(entries, entry)
	}
	return &pb.ListTaskAttemptsResponse{Attempts: entries}, nil
}

// ListTaskAttemptLogs returns one durable attempt-log page. Unspecified
// direction starts from the newest records because failure diagnosis usually
// needs the tail first; each returned page itself remains chronological.
func (h *handler) ListTaskAttemptLogs(ctx context.Context, req *pb.ListTaskAttemptLogsRequest) (*pb.ListTaskAttemptLogsResponse, error) {
	h.incGRPC("ListTaskAttemptLogs")
	if req.GetAttemptId() == "" {
		return nil, status.Error(codes.InvalidArgument, "attempt_id is required")
	}

	direction, err := taskLogDirectionFromProto(req.GetDirection())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	cursor, err := decodeTaskLogCursor(req.GetCursor())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	page, err := h.engine.QueryTaskAttemptLogs(ctx, req.GetAttemptId(), repository.TaskLogQuery{
		Limit:     int(req.GetLimit()),
		Direction: direction,
		Cursor:    cursor,
	})
	if err != nil {
		return nil, status.Errorf(codes.NotFound, "%v", err)
	}
	entries := make([]*pb.TaskAttemptLogEntry, 0, len(page.Logs))
	for _, log := range page.Logs {
		entries = append(entries, &pb.TaskAttemptLogEntry{
			Id: log.ID, TaskId: log.TaskID, Kind: string(log.Kind), Content: log.Content,
			ToolCall: log.ToolCall, OccurredAtUnix: log.OccurredAt.Unix(),
		})
	}
	return &pb.ListTaskAttemptLogsResponse{
		Logs:       entries,
		NextCursor: encodeTaskLogCursor(page.NextCursor),
	}, nil
}

// taskLogDirectionFromProto maps the public protobuf value to the repository query direction.
func taskLogDirectionFromProto(direction pb.TaskLogDirection) (repository.TaskLogDirection, error) {
	switch direction {
	case pb.TaskLogDirection_TASK_LOG_DIRECTION_UNSPECIFIED, pb.TaskLogDirection_TASK_LOG_DIRECTION_BACKWARD:
		return repository.TaskLogDirectionBackward, nil
	case pb.TaskLogDirection_TASK_LOG_DIRECTION_FORWARD:
		return repository.TaskLogDirectionForward, nil
	default:
		return "", fmt.Errorf("invalid task log direction %d", direction)
	}
}

// encodeTaskLogCursor serializes the repository cursor for the public gRPC API.
func encodeTaskLogCursor(cursor *repository.TaskLogCursor) string {
	if cursor == nil {
		return ""
	}
	return strconv.FormatInt(cursor.OccurredAt.UnixNano(), 10) + ":" + strconv.FormatUint(cursor.ID, 10)
}

// decodeTaskLogCursor parses the public cursor back into the repository query position.
func decodeTaskLogCursor(raw string) (*repository.TaskLogCursor, error) {
	if raw == "" {
		return nil, nil
	}
	separator := strings.LastIndexByte(raw, ':')
	if separator <= 0 || separator == len(raw)-1 {
		return nil, errors.New("invalid task log cursor")
	}
	nanos, err := strconv.ParseInt(raw[:separator], 10, 64)
	if err != nil {
		return nil, errors.New("invalid task log cursor timestamp")
	}
	id, err := strconv.ParseUint(raw[separator+1:], 10, 64)
	if err != nil {
		return nil, errors.New("invalid task log cursor id")
	}
	return &repository.TaskLogCursor{OccurredAt: time.Unix(0, nanos).UTC(), ID: id}, nil
}

// StreamEvents 建立服务端流连接，持续推送指定工作流的实时执行事件。
func (h *handler) StreamEvents(req *pb.StreamEventsRequest, stream grpc.ServerStreamingServer[pb.ExecutionEvent]) error {
	h.incGRPC("StreamEvents")
	if req.GetWorkflowId() == "" {
		return status.Error(codes.InvalidArgument, "workflow_id is required")
	}

	ch, cancel, err := h.engine.Subscribe(req.GetWorkflowId())
	if err != nil {
		return status.Errorf(codes.NotFound, "%v", err)
	}
	defer cancel()

	h.logger.Info("StreamEvents started", "workflow_id", req.GetWorkflowId())

	for ev := range ch {
		pbEvent := &pb.ExecutionEvent{
			TaskId:        ev.TaskID,
			AttemptId:     ev.AttemptID,
			Kind:          string(ev.Kind),
			Content:       ev.Content,
			ToolCall:      ev.ToolCall,
			TimestampUnix: ev.Timestamp.Unix(),
		}
		if err := stream.Send(pbEvent); err != nil {
			// 客户端断开或网络异常时尽快返回，释放订阅资源。
			h.logger.Warn("StreamEvents send error", "error", err)
			return err
		}
	}

	h.logger.Info("StreamEvents completed", "workflow_id", req.GetWorkflowId())
	return nil
}

func (h *handler) incGRPC(method string) {
	if h.metrics == nil {
		return
	}
	h.metrics.GRPCRequests.Inc("method", method)
}
