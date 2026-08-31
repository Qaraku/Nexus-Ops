// Package main 是 nexus-cli 的入口程序。
// 该 CLI 通过 gRPC 与 Nexus-Ops 服务端通信，
// 用于提交工作流、查询状态和实时订阅执行事件。
//
// 常用命令：
//
//	nexus-cli workflow submit <file.yaml>
//	nexus-cli workflow list [--limit N]
//	nexus-cli workflow status <id>
//	nexus-cli workflow attempts <workflow-id> <task-id>
//	nexus-cli workflow logs <attempt-id> [--cursor CURSOR]
//	nexus-cli workflow stream <id>
//	nexus-cli workflow cancel <id>
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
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

// rootCmd 构建 Cobra 命令树。
func rootCmd() *cobra.Command {
	root := &cobra.Command{
		Use:   "nexus-cli",
		Short: "CLI client for the Nexus-Ops workflow engine",
		Long: `nexus-cli 通过 gRPC 连接运行中的 Nexus-Ops 服务，
提供工作流提交、查询、日志、实时事件流订阅与取消能力。`,
		// 错误由各命令自行格式化输出，避免 Cobra 二次打印。
		SilenceUsage:  true,
		SilenceErrors: true,
	}

	root.PersistentFlags().StringVar(&serverAddr, "server", "localhost:50051", "gRPC server address (host:port)")
	root.PersistentFlags().BoolVar(&noColor, "no-color", false, "Disable colored output")

	root.AddCommand(workflowCmd())
	return root
}

// workflowCmd 是 workflow 子命令的父命令。
func workflowCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "workflow",
		Short:   "Manage workflows",
		Aliases: []string{"wf"},
	}

	cmd.AddCommand(submitCmd())
	cmd.AddCommand(listCmd())
	cmd.AddCommand(statusCmd())
	cmd.AddCommand(attemptsCmd())
	cmd.AddCommand(logsCmd())
	cmd.AddCommand(streamCmd())
	cmd.AddCommand(cancelCmd())
	return cmd
}

// listCmd 实现 workflow list 命令。
func listCmd() *cobra.Command {
	var limit int32

	cmd := &cobra.Command{
		Use:   "list",
		Short: "List recent workflows",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			f := ncli.NewFormatter(os.Stdout, noColor)

			client, err := ncli.Dial(serverAddr)
			if err != nil {
				f.Error(fmt.Sprintf("Connection failed: %v", err))
				return err
			}
			defer client.Close()

			workflows, err := client.ListWorkflows(cmd.Context(), limit)
			if err != nil {
				f.Error(fmt.Sprintf("List workflows failed: %v", err))
				return err
			}

			f.WorkflowList(workflows)
			return nil
		},
	}

	cmd.Flags().Int32Var(&limit, "limit", 20, "Maximum workflows to return")
	return cmd
}

// submitCmd 实现 workflow submit 命令。
func submitCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "submit <file.yaml>",
		Short: "Submit a new workflow from a YAML file",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			f := ncli.NewFormatter(os.Stdout, noColor)

			// 读取工作流定义文件。
			data, err := ncli.ReadWorkflowFile(args[0])
			if err != nil {
				f.Error(fmt.Sprintf("Failed to read file: %v", err))
				return err
			}
			workflowPath, err := filepath.Abs(args[0])
			if err != nil {
				f.Error(fmt.Sprintf("Failed to resolve workflow path: %v", err))
				return err
			}

			// 建立 gRPC 连接。
			client, err := ncli.Dial(serverAddr)
			if err != nil {
				f.Error(fmt.Sprintf("Connection failed: %v", err))
				return err
			}
			defer client.Close()

			// 提交工作流。
			id, status, err := client.SubmitWorkflowWithBaseDir(cmd.Context(), data, filepath.Dir(workflowPath))
			if err != nil {
				f.Error(fmt.Sprintf("Submit failed: %v", err))
				return err
			}

			f.WorkflowSubmitted(id, status)
			return nil
		},
	}
}

// statusCmd 实现 workflow status 命令。
func statusCmd() *cobra.Command {
	var rawOutput bool

	cmd := &cobra.Command{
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

			f.WorkflowStatus(result.WorkflowID, result.Status, result.Tasks, rawOutput)
			return nil
		},
	}

	cmd.Flags().BoolVar(&rawOutput, "raw", false, "Show full task output/error without truncation")
	return cmd
}

func attemptsCmd() *cobra.Command {
	var rawOutput bool

	cmd := &cobra.Command{
		Use:   "attempts <workflow-id> <task-id>",
		Short: "Show immutable execution history for a task",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			f := ncli.NewFormatter(os.Stdout, noColor)
			client, err := ncli.Dial(serverAddr)
			if err != nil {
				f.Error(fmt.Sprintf("Connection failed: %v", err))
				return err
			}
			defer client.Close()

			attempts, err := client.ListTaskAttempts(cmd.Context(), args[0], args[1])
			if err != nil {
				f.Error(fmt.Sprintf("List attempts failed: %v", err))
				return err
			}
			f.TaskAttempts(args[0], args[1], attempts, rawOutput)
			return nil
		},
	}
	cmd.Flags().BoolVar(&rawOutput, "raw", false, "Show full attempt output and errors")
	return cmd
}

func logsCmd() *cobra.Command {
	var limit int32
	var forward bool
	var cursor string

	cmd := &cobra.Command{
		Use:   "logs <attempt-id>",
		Short: "Show persisted logs for one attempt",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			f := ncli.NewFormatter(os.Stdout, noColor)
			client, err := ncli.Dial(serverAddr)
			if err != nil {
				f.Error(fmt.Sprintf("Connection failed: %v", err))
				return err
			}
			defer client.Close()

			page, err := client.ListTaskAttemptLogs(cmd.Context(), args[0], limit, forward, cursor)
			if err != nil {
				f.Error(fmt.Sprintf("List attempt logs failed: %v", err))
				return err
			}
			f.TaskAttemptLogs(args[0], page)
			return nil
		},
	}
	cmd.Flags().Int32Var(&limit, "limit", 50, "Maximum persisted logs to return")
	cmd.Flags().BoolVar(&forward, "forward", false, "Read from the oldest log instead of the newest")
	cmd.Flags().StringVar(&cursor, "cursor", "", "Continue from a cursor returned by a previous page")
	return cmd
}

// cancelCmd 实现 workflow cancel 命令。
func cancelCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "cancel <workflow-id>",
		Short: "Cancel a workflow and its pending retry plan",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			f := ncli.NewFormatter(cmd.OutOrStdout(), noColor)

			client, err := ncli.Dial(serverAddr)
			if err != nil {
				f.Error(fmt.Sprintf("Connection failed: %v", err))
				return err
			}
			defer client.Close()

			id, status, err := client.CancelWorkflow(cmd.Context(), args[0])
			if err != nil {
				f.Error(fmt.Sprintf("Cancel failed: %v", err))
				return err
			}

			f.WorkflowCancelResult(id, status)
			return nil
		},
	}
}

// streamCmd 实现 workflow stream 命令。
func streamCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "stream <workflow-id>",
		Short: "Stream task execution events in real-time",
		Long: `该命令会建立服务端流式 gRPC 连接，
并在任务执行过程中实时打印事件。
按 Ctrl+C 可安全退出订阅。`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			f := ncli.NewFormatter(os.Stdout, noColor)

			client, err := ncli.Dial(serverAddr)
			if err != nil {
				f.Error(fmt.Sprintf("Connection failed: %v", err))
				return err
			}
			defer client.Close()

			// 绑定进程信号，支持 Ctrl+C 优雅取消流式订阅。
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
