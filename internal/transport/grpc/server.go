// Package grpc 提供 Nexus-Ops 的 gRPC 控制面服务。
// 它暴露工作流提交、状态查询与执行事件流式订阅接口。
package grpc

import (
	"context"
	"fmt"
	"log/slog"
	"net"

	pb "github.com/nexus-ops/nexus-ops/api/proto/v1"
	"github.com/nexus-ops/nexus-ops/internal/engine"
	"github.com/nexus-ops/nexus-ops/internal/observability"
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
	engine *engine.Engine
	logger *slog.Logger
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

	id, err := h.engine.SubmitWorkflow(ctx, []byte(req.GetWorkflowYaml()))
	if err != nil {
		h.logger.Error("SubmitWorkflow failed", "error", err)
		return nil, status.Errorf(codes.Internal, "submit workflow: %v", err)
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

	tasks := make([]*pb.TaskStatusEntry, 0, len(snapshot.Tasks))
	for _, task := range snapshot.Tasks {
		tasks = append(tasks, &pb.TaskStatusEntry{
			TaskId:      task.TaskID,
			Status:      string(task.Status),
			CurrentStep: task.CurrentStep,
			Output:      task.Output,
			Error:       task.Error,
		})
	}

	return &pb.GetWorkflowStatusResponse{
		WorkflowId: snapshot.Workflow.WorkflowID,
		Status:     string(snapshot.Workflow.Status),
		Tasks:      tasks,
	}, nil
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
			Step:          ev.Step,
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
