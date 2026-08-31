package main

import (
	"bytes"
	"context"
	"net"
	"strings"
	"testing"

	pb "github.com/nexus-ops/nexus-ops/api/proto/v1"
	"google.golang.org/grpc"
)

type cancelCommandServer struct {
	pb.UnimplementedNexusEngineServer
	requested chan string
}

func (s *cancelCommandServer) CancelWorkflow(_ context.Context, req *pb.CancelWorkflowRequest) (*pb.CancelWorkflowResponse, error) {
	s.requested <- req.GetWorkflowId()
	return &pb.CancelWorkflowResponse{WorkflowId: req.GetWorkflowId(), Status: "SUCCEEDED"}, nil
}

func TestCancelCmd(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := grpc.NewServer()
	mock := &cancelCommandServer{requested: make(chan string, 1)}
	pb.RegisterNexusEngineServer(srv, mock)
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	previousAddr, previousNoColor := serverAddr, noColor
	serverAddr, noColor = lis.Addr().String(), true
	defer func() {
		serverAddr, noColor = previousAddr, previousNoColor
	}()

	cmd := cancelCmd()
	var output bytes.Buffer
	cmd.SetOut(&output)
	cmd.SetErr(&output)
	cmd.SetArgs([]string{"wf-cancel-123"})
	if err := cmd.ExecuteContext(context.Background()); err != nil {
		t.Fatalf("cancel command: %v", err)
	}

	if requested := <-mock.requested; requested != "wf-cancel-123" {
		t.Fatalf("requested workflow = %q, want wf-cancel-123", requested)
	}
	for _, want := range []string{"Workflow Cancel Result", "wf-cancel-123", "SUCCEEDED"} {
		if !strings.Contains(output.String(), want) {
			t.Fatalf("cancel output missing %q: %s", want, output.String())
		}
	}
}

func TestWorkflowCmdIncludesCancel(t *testing.T) {
	cmd, _, err := workflowCmd().Find([]string{"cancel"})
	if err != nil {
		t.Fatalf("find cancel command: %v", err)
	}
	if cmd.Name() != "cancel" {
		t.Fatalf("workflow subcommand = %q, want cancel", cmd.Name())
	}
}
