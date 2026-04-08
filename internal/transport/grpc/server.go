// Package grpc implements the gRPC control-plane server for Nexus-Ops.
// It exposes RPCs for workflow submission, status queries, and
// server-streaming endpoints for workflow progress observation.
package grpc

import (
	"context"
	"fmt"
	"log/slog"
	"net"

	pb "github.com/nexus-ops/nexus-ops/api/proto/v1"
	"github.com/nexus-ops/nexus-ops/internal/engine"
	"github.com/nexus-ops/nexus-ops/pkg/types"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Server wraps a gRPC server and the Nexus-Ops engine.
type Server struct {
	grpcServer *grpc.Server
	engine     *engine.Engine
	logger     *slog.Logger
}

// handler implements the generated NexusEngineServer interface.
type handler struct {
	pb.UnimplementedNexusEngineServer
	engine *engine.Engine
	logger *slog.Logger
}

// NewServer creates a gRPC server with the engine wired in.
// Optional grpc.ServerOption values (e.g., interceptors) are forwarded
// to the underlying gRPC server constructor.
func NewServer(eng *engine.Engine, logger *slog.Logger, opts ...grpc.ServerOption) *Server {
	srv := grpc.NewServer(opts...)
	h := &handler{engine: eng, logger: logger}
	pb.RegisterNexusEngineServer(srv, h)

	return &Server{
		grpcServer: srv,
		engine:     eng,
		logger:     logger,
	}
}

// Serve starts the gRPC server on the given port. It blocks until the
// server is stopped. Call GracefulStop() to shut it down cleanly.
func (s *Server) Serve(port int) error {
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	if err != nil {
		return fmt.Errorf("grpc: listen on port %d: %w", port, err)
	}
	s.logger.Info("gRPC server listening", "port", port)
	return s.grpcServer.Serve(lis)
}

// GracefulStop gracefully stops the gRPC server.
func (s *Server) GracefulStop() {
	s.logger.Info("gRPC server shutting down")
	s.grpcServer.GracefulStop()
}

// --- RPC Implementations ---

// SubmitWorkflow accepts a workflow YAML definition and begins execution.
func (h *handler) SubmitWorkflow(ctx context.Context, req *pb.SubmitWorkflowRequest) (*pb.SubmitWorkflowResponse, error) {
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

// GetWorkflowStatus returns the current status of a running workflow.
func (h *handler) GetWorkflowStatus(ctx context.Context, req *pb.GetWorkflowStatusRequest) (*pb.GetWorkflowStatusResponse, error) {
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

// StreamEvents opens a server-streaming connection that emits
// real-time execution events for a given workflow.
func (h *handler) StreamEvents(req *pb.StreamEventsRequest, stream grpc.ServerStreamingServer[pb.ExecutionEvent]) error {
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
			h.logger.Warn("StreamEvents send error", "error", err)
			return err
		}
	}

	h.logger.Info("StreamEvents completed", "workflow_id", req.GetWorkflowId())
	return nil
}
