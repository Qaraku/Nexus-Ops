// Package cli 提供 nexus-cli 的终端格式化能力。
// 该文件负责将任务执行事件渲染为结构化、可读性更高的终端输出，
// 包括 ANSI 颜色、框线符号与实时流式展示样式。
package cli

import (
	"fmt"
	"io"
	"strings"
	"time"
)

// 终端输出使用的 ANSI 颜色码。
const (
	Reset     = "\033[0m"
	Bold      = "\033[1m"
	Dim       = "\033[2m"
	Italic    = "\033[3m"
	Underline = "\033[4m"

	Red     = "\033[31m"
	Green   = "\033[32m"
	Yellow  = "\033[33m"
	Blue    = "\033[34m"
	Magenta = "\033[35m"
	Cyan    = "\033[36m"
	White   = "\033[37m"

	BgRed   = "\033[41m"
	BgGreen = "\033[42m"
	BgBlue  = "\033[44m"
)

// EventKindStyle 定义执行步骤对应的颜色、图标与标签。
type EventKindStyle struct {
	Color string
	Icon  string
	Label string
}

// EventKindStyles 定义各执行步骤的视觉样式。
var EventKindStyles = map[string]EventKindStyle{
	"start":  {Color: Cyan, Icon: "▶", Label: "START"},
	"tool":   {Color: Yellow, Icon: "🔧", Label: "TOOL"},
	"finish": {Color: Green, Icon: "✓", Label: "FINISH"},
	"error":  {Color: Red, Icon: "✗", Label: "ERROR"},
}

// EventData 表示渲染执行事件所需的数据字段。
type EventData struct {
	TaskID    string
	AttemptID string
	Kind      string
	Content   string
	ToolCall  string
	Timestamp time.Time
}

// Formatter 负责渲染 CLI 输出。
// 可通过 noColor 在非 TTY 场景（如管道、CI）关闭颜色控制符。
type Formatter struct {
	w       io.Writer
	noColor bool
	taskIdx map[string]int // 为每个任务分配稳定的颜色索引。
}

// NewFormatter 创建写入到 w 的 Formatter。
// 当 noColor=true 时，输出不包含 ANSI 转义序列。
func NewFormatter(w io.Writer, noColor bool) *Formatter {
	return &Formatter{
		w:       w,
		noColor: noColor,
		taskIdx: make(map[string]int),
	}
}

// taskColors 循环分配，尽量让不同任务具备可区分颜色。
var taskColors = []string{Blue, Cyan, Green, Yellow, Magenta, Red}

// taskColor 为给定任务 ID 返回稳定颜色。
func (f *Formatter) taskColor(taskID string) string {
	if f.noColor {
		return ""
	}
	idx, ok := f.taskIdx[taskID]
	if !ok {
		idx = len(f.taskIdx) % len(taskColors)
		f.taskIdx[taskID] = idx
	}
	return taskColors[idx]
}

// c 为文本包裹颜色码，并遵循 noColor 配置。
func (f *Formatter) c(color, text string) string {
	if f.noColor {
		return text
	}
	return color + text + Reset
}

// Header 输出带样式的标题块。
func (f *Formatter) Header(title string) {
	line := strings.Repeat("─", 60)
	fmt.Fprintf(f.w, "\n%s\n  %s\n%s\n\n",
		f.c(Dim, "┌"+line+"┐"),
		f.c(Bold+Cyan, title),
		f.c(Dim, "└"+line+"┘"),
	)
}

// Success 输出绿色成功信息。
func (f *Formatter) Success(msg string) {
	fmt.Fprintf(f.w, "%s %s\n", f.c(Green+Bold, "✓"), msg)
}

// Error 输出红色错误信息。
func (f *Formatter) Error(msg string) {
	fmt.Fprintf(f.w, "%s %s\n", f.c(Red+Bold, "✗"), msg)
}

// Info 输出信息型键值行。
func (f *Formatter) Info(key, value string) {
	fmt.Fprintf(f.w, "  %s %s\n", f.c(Dim, key+":"), f.c(White, value))
}

// StatusBadge 返回状态徽章文本（按状态着色）。
func (f *Formatter) StatusBadge(status string) string {
	switch strings.ToUpper(status) {
	case "SUCCEEDED":
		return f.c(Green+Bold, "● SUCCEEDED")
	case "RUNNING":
		return f.c(Yellow+Bold, "◉ RUNNING")
	case "PENDING":
		return f.c(Blue, "○ PENDING")
	case "FAILED":
		return f.c(Red+Bold, "✗ FAILED")
	case "CANCELLED":
		return f.c(Dim, "⊘ CANCELLED")
	case "LOST":
		return f.c(Red+Bold, "✗ LOST")
	case "ABANDONED":
		return f.c(Yellow+Bold, "! ABANDONED")
	case "START_FAILED", "TIMED_OUT", "PERSISTENCE_FAILED":
		return f.c(Red+Bold, "✗ "+strings.ToUpper(status))
	default:
		return status
	}
}

// RenderEvent 将单条执行事件格式化为终端展示文本。
func (f *Formatter) RenderEvent(ev EventData) string {
	style, ok := EventKindStyles[ev.Kind]
	if !ok {
		style = EventKindStyle{Color: White, Icon: "•", Label: strings.ToUpper(ev.Kind)}
	}

	ts := ev.Timestamp.Format("15:04:05.000")

	taskClr := f.taskColor(ev.TaskID)
	taskLabel := ev.TaskID
	if ev.AttemptID != "" {
		taskLabel += " [attempt " + ev.AttemptID + "]"
	}
	task := f.c(taskClr+Bold, taskLabel)
	step := f.c(style.Color+Bold, fmt.Sprintf("%s %s", style.Icon, style.Label))
	timestamp := f.c(Dim, ts)

	header := fmt.Sprintf("%s  %s  %s", timestamp, task, step)

	// 内容过长时截断，避免刷屏影响可读性。
	content := ev.Content
	if len(content) > 300 {
		content = content[:297] + "..."
	}

	var sb strings.Builder
	sb.WriteString(header + "\n")

	// 内容相对标题缩进，形成清晰层级。
	for _, line := range strings.Split(content, "\n") {
		if line != "" {
			sb.WriteString(fmt.Sprintf("  %s  %s\n", f.c(Dim, "│"), line))
		}
	}

	// 如存在工具调用信息，则额外展示工具徽章。
	if ev.ToolCall != "" {
		toolBadge := f.c(Green+Bold, "🔧 "+ev.ToolCall)
		sb.WriteString(fmt.Sprintf("  %s  %s\n", f.c(Dim, "│"), toolBadge))
	}

	return sb.String()
}

// StreamHeader 输出事件流会话头部。
func (f *Formatter) StreamHeader(workflowID string) {
	f.Header("Streaming Events — " + workflowID)
	fmt.Fprintf(f.w, "  %s\n\n",
		f.c(Dim, "Press Ctrl+C to stop streaming"))
}

// StreamFooter 输出事件流结束时的尾部信息。
func (f *Formatter) StreamFooter(eventCount int) {
	fmt.Fprintf(f.w, "\n%s\n",
		f.c(Dim, strings.Repeat("─", 62)))
	f.Success(fmt.Sprintf("Stream complete — %d events received", eventCount))
}

// WorkflowSubmitted 输出工作流提交成功结果。
func (f *Formatter) WorkflowSubmitted(id, status string) {
	f.Header("Workflow Submitted")
	f.Info("ID", id)
	f.Info("Status", f.StatusBadge(status))
}

// WorkflowCancelResult 输出工作流取消请求完成后的真实状态。
func (f *Formatter) WorkflowCancelResult(id, status string) {
	f.Header("Workflow Cancel Result")
	f.Info("ID", id)
	f.Info("Status", f.StatusBadge(status))
}

// WorkflowList 输出最近工作流列表。
func (f *Formatter) WorkflowList(workflows []WorkflowListEntry) {
	f.Header("Workflow List")
	f.Info("Count", fmt.Sprintf("%d", len(workflows)))

	if len(workflows) == 0 {
		fmt.Fprintf(f.w, "\n  %s\n\n", f.c(Dim, "No workflows found"))
		return
	}

	fmt.Fprintf(f.w, "\n  %s\n", f.c(Bold, "Workflows:"))
	for _, wf := range workflows {
		timestamp := "-"
		if !wf.SubmittedAt.IsZero() {
			timestamp = wf.SubmittedAt.Local().Format("2006-01-02 15:04:05")
		}

		fmt.Fprintf(f.w, "    %s  %s  %s  %s\n",
			f.c(Dim, "├─"),
			f.c(Bold, wf.WorkflowID),
			f.StatusBadge(wf.Status),
			f.c(Dim, timestamp),
		)
	}
	fmt.Fprintln(f.w)
}

// WorkflowStatus 输出工作流当前状态及任务明细。
// rawOutput=true 时，任务 output/error 以完整原文模式展示，不做截断。
func (f *Formatter) WorkflowStatus(id, status string, tasks []TaskEntry, rawOutput bool) {
	f.Header("Workflow Status")
	f.Info("ID", id)
	f.Info("Status", f.StatusBadge(status))

	if len(tasks) > 0 {
		fmt.Fprintf(f.w, "\n  %s\n", f.c(Bold, "Tasks:"))
		for _, a := range tasks {
			badge := f.StatusBadge(a.Status)
			fmt.Fprintf(f.w, "    %s  %s",
				f.c(Dim, "├─"),
				f.c(Bold, a.TaskID),
			)
			fmt.Fprintf(f.w, "  %s", badge)
			if a.CurrentStep != "" {
				fmt.Fprintf(f.w, "  %s", f.c(Dim, "("+a.CurrentStep+")"))
			}
			fmt.Fprintln(f.w)

			if a.Error != "" {
				f.renderTaskField("error", a.Error, Red, rawOutput)
			}

			if a.Output != "" {
				f.renderTaskField("output", a.Output, Dim, rawOutput)
			}
		}
	}
	fmt.Fprintln(f.w)
}

// TaskAttempts renders immutable attempt history for one workflow task.
func (f *Formatter) TaskAttempts(workflowID, taskID string, attempts []AttemptEntry, rawOutput bool) {
	f.Header("Task Attempts")
	f.Info("Workflow", workflowID)
	f.Info("Task", taskID)
	if len(attempts) == 0 {
		fmt.Fprintf(f.w, "\n  %s\n\n", f.c(Dim, "No attempts found"))
		return
	}

	fmt.Fprintf(f.w, "\n  %s\n", f.c(Bold, "Attempts:"))
	for _, attempt := range attempts {
		fmt.Fprintf(f.w, "    %s  %s  %s\n",
			f.c(Dim, "├─"),
			f.c(Bold, fmt.Sprintf("Attempt #%d", attempt.AttemptNumber)),
			f.StatusBadge(attempt.Status),
		)
		f.attemptInfo("id", attempt.AttemptID)
		f.attemptInfo("failure kind", attempt.FailureKind)
		if attempt.ExitCode != nil {
			f.attemptInfo("exit code", fmt.Sprintf("%d", *attempt.ExitCode))
		}
		f.attemptInfo("exit signal", attempt.ExitSignal)
		f.attemptTime("created", attempt.CreatedAt)
		f.attemptTime("started", attempt.StartedAt)
		f.attemptTime("finished", attempt.FinishedAt)
		f.attemptTime("recovered", attempt.RecoveredAt)
		if attempt.RecoveryReason != "" {
			f.renderTaskField("recovery reason", attempt.RecoveryReason, Yellow, rawOutput)
		}
		if attempt.ErrorSummary != "" {
			f.renderTaskField("error", attempt.ErrorSummary, Red, rawOutput)
		}
		if attempt.Output != "" {
			f.renderTaskField("output", attempt.Output, Dim, rawOutput)
		}
	}
	fmt.Fprintln(f.w)
}

func (f *Formatter) attemptInfo(label, value string) {
	if value == "" {
		return
	}
	fmt.Fprintf(f.w, "      %s %s\n", f.c(Dim, "│ "+label+":"), f.c(White, value))
}

func (f *Formatter) attemptTime(label string, value time.Time) {
	if value.IsZero() {
		return
	}
	f.attemptInfo(label, value.UTC().Format("2006-01-02 15:04:05.000Z07:00"))
}

// TaskAttemptLogs renders a chronological page of persisted execution events.
func (f *Formatter) TaskAttemptLogs(attemptID string, page AttemptLogPage) {
	f.Header("Attempt Logs")
	f.Info("Attempt", attemptID)
	if len(page.Logs) == 0 {
		fmt.Fprintf(f.w, "\n  %s\n", f.c(Dim, "No persisted logs found"))
	} else {
		fmt.Fprintf(f.w, "\n  %s\n", f.c(Bold, "Logs:"))
		for _, log := range page.Logs {
			timestamp := "-"
			if !log.OccurredAt.IsZero() {
				timestamp = log.OccurredAt.UTC().Format("2006-01-02 15:04:05.000Z07:00")
			}
			fmt.Fprintf(f.w, "    %s  %s  %s  %s\n",
				f.c(Dim, "├─"), timestamp, f.c(Bold, log.Kind), f.c(Dim, fmt.Sprintf("#%d", log.ID)))
			for _, line := range strings.Split(log.Content, "\n") {
				if line != "" {
					fmt.Fprintf(f.w, "      %s %s\n", f.c(Dim, "│"), line)
				}
			}
			if log.ToolCall != "" {
				fmt.Fprintf(f.w, "      %s %s\n", f.c(Dim, "│ tool:"), f.c(Green, log.ToolCall))
			}
		}
	}
	if page.NextCursor != "" {
		f.Info("Next cursor", page.NextCursor)
	}
	fmt.Fprintln(f.w)
}

func (f *Formatter) renderTaskField(label, value, color string, raw bool) {
	if !raw {
		fmt.Fprintf(f.w, "      %s %s\n",
			f.c(Dim, "│ "+label+":"),
			f.c(color, summarizeText(value, 220)),
		)
		return
	}

	trimmed := strings.TrimSuffix(value, "\n")
	fmt.Fprintf(f.w, "      %s\n", f.c(Dim, "│ "+label+" (raw):"))
	for _, line := range strings.Split(trimmed, "\n") {
		fmt.Fprintf(f.w, "      %s %s\n",
			f.c(Dim, "│"),
			f.c(color, line),
		)
	}
}

func summarizeText(s string, max int) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	s = strings.ReplaceAll(s, "\n", " ")
	if max <= 3 || len(s) <= max {
		return s
	}
	return s[:max-3] + "..."
}

// TaskEntry 表示用于展示的任务状态项。
type TaskEntry struct {
	TaskID      string
	Status      string
	CurrentStep string
	Output      string
	Error       string
}

// WorkflowListEntry 表示 workflow list 输出项。
type WorkflowListEntry struct {
	WorkflowID  string
	Status      string
	SubmittedAt time.Time
}
