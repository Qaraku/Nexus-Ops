// Package cli implements the nexus-cli command-line client.
// It wraps gRPC client calls and provides a Cobra command tree
// for workflow submission, status queries, and event streaming.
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

// Client wraps the gRPC connection and service stub.
type Client struct {
	conn   *grpc.ClientConn
	engine pb.NexusEngineClient
}

// Dial establishes a gRPC connection to the nexus-ops server.
func Dial(addr string) (*Client, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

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

// NewClientFromStub creates a Client from an existing gRPC stub
// (used in tests with a mock server).
func NewClientFromStub(stub pb.NexusEngineClient) *Client {
	return &Client{engine: stub}
}

// Close closes the underlying gRPC connection.
func (c *Client) Close() error {
	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}

// SubmitWorkflow reads a YAML file and submits it to the server.
func (c *Client) SubmitWorkflow(ctx context.Context, yamlData []byte) (id string, status string, err error) {
	resp, err := c.engine.SubmitWorkflow(ctx, &pb.SubmitWorkflowRequest{
		WorkflowYaml: string(yamlData),
	})
	if err != nil {
		return "", "", fmt.Errorf("submit workflow: %w", err)
	}
	return resp.GetWorkflowId(), resp.GetStatus(), nil
}

// WorkflowStatus queries the current state of a workflow.
func (c *Client) WorkflowStatus(ctx context.Context, workflowID string) (*StatusResult, error) {
	resp, err := c.engine.GetWorkflowStatus(ctx, &pb.GetWorkflowStatusRequest{
		WorkflowId: workflowID,
	})
	if err != nil {
		return nil, fmt.Errorf("get status: %w", err)
	}

	agents := make([]AgentEntry, 0, len(resp.GetAgents()))
	for _, a := range resp.GetAgents() {
		agents = append(agents, AgentEntry{
			AgentID:     a.GetAgentId(),
			Status:      a.GetStatus(),
			CurrentStep: a.GetCurrentStep(),
		})
	}

	return &StatusResult{
		WorkflowID: resp.GetWorkflowId(),
		Status:     resp.GetStatus(),
		Agents:     agents,
	}, nil
}

// StatusResult holds the parsed workflow status.
type StatusResult struct {
	WorkflowID string
	Status     string
	Agents     []AgentEntry
}

// StreamEvents opens a server-streaming connection and calls the
// handler for each event. Returns the total count of events received.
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
			// Context cancellation is expected on Ctrl+C.
			if ctx.Err() != nil {
				return count, nil
			}
			return count, fmt.Errorf("recv event: %w", err)
		}

		handler(EventData{
			AgentID:   ev.GetAgentId(),
			Step:      ev.GetStep(),
			Content:   ev.GetContent(),
			ToolCall:  ev.GetToolCall(),
			Timestamp: time.Unix(ev.GetTimestampUnix(), 0),
		})
		count++
	}
}

// ReadWorkflowFile reads and validates a workflow YAML file from disk.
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
