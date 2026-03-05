// Package main is the entry point for the nexus-cli, a command-line
// client for interacting with the Nexus-Ops workflow engine.
//
// Usage:
//
//	nexus-cli workflow submit <file.yaml>
//	nexus-cli workflow status <id>
//	nexus-cli workflow stream <id>
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	ncli "github.com/nexus-ops/nexus-ops/internal/cli"
	"github.com/spf13/cobra"
)

var (
	serverAddr string
	noColor    bool
)

func main() {
	if err := rootCmd().Execute(); err != nil {
		os.Exit(1)
	}
}

// rootCmd builds the Cobra command tree.
func rootCmd() *cobra.Command {
	root := &cobra.Command{
		Use:   "nexus-cli",
		Short: "CLI client for the Nexus-Ops workflow engine",
		Long: `nexus-cli connects to a running Nexus-Ops server via gRPC
and provides commands to submit workflows, query status,
and stream agent reasoning events in real-time.`,
		SilenceUsage:  true,
		SilenceErrors: true,
	}

	root.PersistentFlags().StringVar(&serverAddr, "server", "localhost:50051", "gRPC server address (host:port)")
	root.PersistentFlags().BoolVar(&noColor, "no-color", false, "Disable colored output")

	root.AddCommand(workflowCmd())
	return root
}

// workflowCmd is the parent command for workflow operations.
func workflowCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "workflow",
		Short:   "Manage workflows",
		Aliases: []string{"wf"},
	}

	cmd.AddCommand(submitCmd())
	cmd.AddCommand(statusCmd())
	cmd.AddCommand(streamCmd())
	return cmd
}

// submitCmd implements `nexus-cli workflow submit <file.yaml>`.
func submitCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "submit <file.yaml>",
		Short: "Submit a new workflow from a YAML file",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			f := ncli.NewFormatter(os.Stdout, noColor)

			// Read the workflow file.
			data, err := ncli.ReadWorkflowFile(args[0])
			if err != nil {
				f.Error(fmt.Sprintf("Failed to read file: %v", err))
				return err
			}

			// Connect to server.
			client, err := ncli.Dial(serverAddr)
			if err != nil {
				f.Error(fmt.Sprintf("Connection failed: %v", err))
				return err
			}
			defer client.Close()

			// Submit.
			id, status, err := client.SubmitWorkflow(cmd.Context(), data)
			if err != nil {
				f.Error(fmt.Sprintf("Submit failed: %v", err))
				return err
			}

			f.WorkflowSubmitted(id, status)
			return nil
		},
	}
}

// statusCmd implements `nexus-cli workflow status <id>`.
func statusCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "status <workflow-id>",
		Short: "Query the current state of a workflow",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			f := ncli.NewFormatter(os.Stdout, noColor)

			client, err := ncli.Dial(serverAddr)
			if err != nil {
				f.Error(fmt.Sprintf("Connection failed: %v", err))
				return err
			}
			defer client.Close()

			result, err := client.WorkflowStatus(cmd.Context(), args[0])
			if err != nil {
				f.Error(fmt.Sprintf("Status query failed: %v", err))
				return err
			}

			f.WorkflowStatus(result.WorkflowID, result.Status, result.Agents)
			return nil
		},
	}
}

// streamCmd implements `nexus-cli workflow stream <id>`.
func streamCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "stream <workflow-id>",
		Short: "Stream agent reasoning events in real-time",
		Long: `Opens a server-streaming gRPC connection and prints each
reasoning event with colored formatting as agents execute.
Press Ctrl+C to stop streaming.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			f := ncli.NewFormatter(os.Stdout, noColor)

			client, err := ncli.Dial(serverAddr)
			if err != nil {
				f.Error(fmt.Sprintf("Connection failed: %v", err))
				return err
			}
			defer client.Close()

			// Set up signal handling for graceful Ctrl+C.
			ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
			defer stop()

			f.StreamHeader(args[0])

			count, err := client.StreamEvents(ctx, args[0], func(ev ncli.EventData) {
				fmt.Fprint(os.Stdout, f.RenderEvent(ev))
			})

			f.StreamFooter(count)

			if err != nil {
				f.Error(fmt.Sprintf("Stream error: %v", err))
				return err
			}

			return nil
		},
	}
}
