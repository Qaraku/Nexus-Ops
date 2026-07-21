// Package cli 实现 nexus-cli 命令行客户端。
// 该包封装 gRPC 客户端调用，并提供工作流提交、状态查询、
// 事件流订阅等命令所需的核心能力。
package cli

import (
	"context"
	"fmt"
	"io"
	"os"
	"time"

	pb "github.com/nexus-ops/nexus-ops/api/proto/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Client 封装 gRPC 连接与服务桩。
type Client struct {
	conn   *grpc.ClientConn
	engine pb.NexusEngineClient
}

// Dial 与 nexus-ops 服务端建立 gRPC 连接。
func Dial(addr string) (*Client, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// WithBlock 保证在超时窗口内完成握手，失败则直接返回错误。
	conn, err := grpc.DialContext(ctx, addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	if err != nil {
		return nil, fmt.Errorf("dial %s: %w", addr, err)
	}

	return &Client{
		conn:   conn,
		engine: pb.NewNexusEngineClient(conn),
	}, nil
}

// NewClientFromStub 使用已有 gRPC 桩构造 Client。
// 常用于单元测试中注入 mock 实现。
func NewClientFromStub(stub pb.NexusEngineClient) *Client {
	return &Client{engine: stub}
}

// Close 关闭底层 gRPC 连接。
func (c *Client) Close() error {
	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}

// SubmitWorkflow 提交 YAML 工作流内容到服务端。
func (c *Client) SubmitWorkflow(ctx context.Context, yamlData []byte) (id string, status string, err error) {
	resp, err := c.engine.SubmitWorkflow(ctx, &pb.SubmitWorkflowRequest{
		WorkflowYaml: string(yamlData),
	})
	if err != nil {
		return "", "", fmt.Errorf("submit workflow: %w", err)
	}
	return resp.GetWorkflowId(), resp.GetStatus(), nil
}

// ListWorkflows 查询最近的工作流列表。
func (c *Client) ListWorkflows(ctx context.Context, limit int32) ([]WorkflowListEntry, error) {
	resp, err := c.engine.ListWorkflows(ctx, &pb.ListWorkflowsRequest{Limit: limit})
	if err != nil {
		return nil, fmt.Errorf("list workflows: %w", err)
	}

	workflows := make([]WorkflowListEntry, 0, len(resp.GetWorkflows()))
	for _, item := range resp.GetWorkflows() {
		workflows = append(workflows, WorkflowListEntry{
			WorkflowID:  item.GetWorkflowId(),
			Status:      item.GetStatus(),
			SubmittedAt: time.Unix(item.GetSubmittedAtUnix(), 0).UTC(),
		})
	}

	return workflows, nil
}

// WorkflowStatus 查询工作流当前状态。
func (c *Client) WorkflowStatus(ctx context.Context, workflowID string) (*StatusResult, error) {
	resp, err := c.engine.GetWorkflowStatus(ctx, &pb.GetWorkflowStatusRequest{
		WorkflowId: workflowID,
	})
	if err != nil {
		return nil, fmt.Errorf("get status: %w", err)
	}

	tasks := make([]TaskEntry, 0, len(resp.GetTasks()))
	for _, t := range resp.GetTasks() {
		tasks = append(tasks, TaskEntry{
			TaskID:      t.GetTaskId(),
			Status:      t.GetStatus(),
			CurrentStep: t.GetCurrentStep(),
			Output:      t.GetOutput(),
			Error:       t.GetError(),
		})
	}

	return &StatusResult{
		WorkflowID: resp.GetWorkflowId(),
		Status:     resp.GetStatus(),
		Tasks:      tasks,
	}, nil
}

// StatusResult 表示解析后的工作流状态结果。
type StatusResult struct {
	WorkflowID string
	Status     string
	Tasks      []TaskEntry
}

// StreamEvents 打开服务端流并逐条回调 handler 处理事件。
// 返回成功接收的事件总数。
func (c *Client) StreamEvents(ctx context.Context, workflowID string, handler func(EventData)) (int, error) {
	stream, err := c.engine.StreamEvents(ctx, &pb.StreamEventsRequest{
		WorkflowId: workflowID,
	})
	if err != nil {
		return 0, fmt.Errorf("stream events: %w", err)
	}

	count := 0
	for {
		ev, err := stream.Recv()
		if err == io.EOF {
			return count, nil
		}
		if err != nil {
			// 用户主动中断（如 Ctrl+C）属于预期行为，按正常结束处理。
			if ctx.Err() != nil {
				return count, nil
			}
			return count, fmt.Errorf("recv event: %w", err)
		}

		handler(EventData{
			TaskID:    ev.GetTaskId(),
			AttemptID: ev.GetAttemptId(),
			Step:      ev.GetStep(),
			Content:   ev.GetContent(),
			ToolCall:  ev.GetToolCall(),
			Timestamp: time.Unix(ev.GetTimestampUnix(), 0),
		})
		count++
	}
}

// ReadWorkflowFile 从磁盘读取并校验工作流 YAML 文件。
func ReadWorkflowFile(path string) ([]byte, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read file %s: %w", path, err)
	}
	if len(data) == 0 {
		return nil, fmt.Errorf("file %s is empty", path)
	}
	return data, nil
}
