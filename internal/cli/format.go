// Package cli provides terminal formatting utilities for the nexus-cli.
// It renders agent reasoning events with ANSI colors, box-drawing
// characters, and structured layout for real-time workflow observation.
package cli

import (
	"fmt"
	"io"
	"strings"
	"time"
)

// ANSI color codes for terminal output.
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

// StepStyle maps reasoning step names to color and icon pairs.
type StepStyle struct {
	Color string
	Icon  string
	Label string
}

// StepStyles defines the visual style for each agent reasoning step.
var StepStyles = map[string]StepStyle{
	"observe":  {Color: Cyan, Icon: "👁 ", Label: "OBSERVE"},
	"think":    {Color: Yellow, Icon: "🧠", Label: "THINK"},
	"act":      {Color: Green, Icon: "⚡", Label: "ACT"},
	"reflect":  {Color: Magenta, Icon: "💭", Label: "REFLECT"},
	"recall":   {Color: Blue, Icon: "🔍", Label: "RECALL"},
	"remember": {Color: Cyan, Icon: "💾", Label: "REMEMBER"},
}

// EventData holds the fields needed to render a reasoning event.
type EventData struct {
	AgentID   string
	Step      string
	Content   string
	ToolCall  string
	Timestamp time.Time
}

// Formatter renders CLI output with ANSI colors. It can be configured
// to disable colors for non-TTY outputs (piping, CI).
type Formatter struct {
	w        io.Writer
	noColor  bool
	agentIdx map[string]int // Assigns a stable color index per agent.
}

// NewFormatter creates a Formatter that writes to w.
// Set noColor=true to strip all ANSI escape sequences.
func NewFormatter(w io.Writer, noColor bool) *Formatter {
	return &Formatter{
		w:        w,
		noColor:  noColor,
		agentIdx: make(map[string]int),
	}
}

// agentColors are rotated to give each agent a distinct color.
var agentColors = []string{Blue, Cyan, Green, Yellow, Magenta, Red}

// agentColor returns a stable color for the given agent ID.
func (f *Formatter) agentColor(agentID string) string {
	if f.noColor {
		return ""
	}
	idx, ok := f.agentIdx[agentID]
	if !ok {
		idx = len(f.agentIdx) % len(agentColors)
		f.agentIdx[agentID] = idx
	}
	return agentColors[idx]
}

// c wraps text in a color code, respecting the noColor flag.
func (f *Formatter) c(color, text string) string {
	if f.noColor {
		return text
	}
	return color + text + Reset
}

// Header prints a styled header block.
func (f *Formatter) Header(title string) {
	line := strings.Repeat("─", 60)
	fmt.Fprintf(f.w, "\n%s\n  %s\n%s\n\n",
		f.c(Dim, "┌"+line+"┐"),
		f.c(Bold+Cyan, title),
		f.c(Dim, "└"+line+"┘"),
	)
}

// Success prints a green success message.
func (f *Formatter) Success(msg string) {
	fmt.Fprintf(f.w, "%s %s\n", f.c(Green+Bold, "✓"), msg)
}

// Error prints a red error message.
func (f *Formatter) Error(msg string) {
	fmt.Fprintf(f.w, "%s %s\n", f.c(Red+Bold, "✗"), msg)
}

// Info prints a blue info message.
func (f *Formatter) Info(key, value string) {
	fmt.Fprintf(f.w, "  %s %s\n", f.c(Dim, key+":"), f.c(White, value))
}

// StatusBadge returns a colored status string.
func (f *Formatter) StatusBadge(status string) string {
	switch strings.ToUpper(status) {
	case "COMPLETED":
		return f.c(Green+Bold, "● COMPLETED")
	case "RUNNING":
		return f.c(Yellow+Bold, "◉ RUNNING")
	case "PENDING":
		return f.c(Blue, "○ PENDING")
	case "FAILED":
		return f.c(Red+Bold, "✗ FAILED")
	case "CANCELLED":
		return f.c(Dim, "⊘ CANCELLED")
	default:
		return status
	}
}

// RenderEvent formats a single reasoning event for terminal display.
func (f *Formatter) RenderEvent(ev EventData) string {
	style, ok := StepStyles[ev.Step]
	if !ok {
		style = StepStyle{Color: White, Icon: "•", Label: strings.ToUpper(ev.Step)}
	}

	ts := ev.Timestamp.Format("15:04:05.000")

	agentClr := f.agentColor(ev.AgentID)
	agent := f.c(agentClr+Bold, ev.AgentID)
	step := f.c(style.Color+Bold, fmt.Sprintf("%s %s", style.Icon, style.Label))
	timestamp := f.c(Dim, ts)

	header := fmt.Sprintf("%s  %s  %s", timestamp, agent, step)

	// Truncate very long content for readability.
	content := ev.Content
	if len(content) > 300 {
		content = content[:297] + "..."
	}

	var sb strings.Builder
	sb.WriteString(header + "\n")

	// Indent the content under the header.
	for _, line := range strings.Split(content, "\n") {
		if line != "" {
			sb.WriteString(fmt.Sprintf("  %s  %s\n", f.c(Dim, "│"), line))
		}
	}

	// Show tool call badge if present.
	if ev.ToolCall != "" {
		toolBadge := f.c(Green+Bold, "🔧 "+ev.ToolCall)
		sb.WriteString(fmt.Sprintf("  %s  %s\n", f.c(Dim, "│"), toolBadge))
	}

	return sb.String()
}

// StreamHeader prints the header for a streaming session.
func (f *Formatter) StreamHeader(workflowID string) {
	f.Header("Streaming Events — " + workflowID)
	fmt.Fprintf(f.w, "  %s\n\n",
		f.c(Dim, "Press Ctrl+C to stop streaming"))
}

// StreamFooter prints the footer when streaming ends.
func (f *Formatter) StreamFooter(eventCount int) {
	fmt.Fprintf(f.w, "\n%s\n",
		f.c(Dim, strings.Repeat("─", 62)))
	f.Success(fmt.Sprintf("Stream complete — %d events received", eventCount))
}

// WorkflowSubmitted prints the result of a successful submit.
func (f *Formatter) WorkflowSubmitted(id, status string) {
	f.Header("Workflow Submitted")
	f.Info("ID", id)
	f.Info("Status", f.StatusBadge(status))
}

// WorkflowStatus prints the full status of a workflow.
func (f *Formatter) WorkflowStatus(id, status string, agents []AgentEntry) {
	f.Header("Workflow Status")
	f.Info("ID", id)
	f.Info("Status", f.StatusBadge(status))

	if len(agents) > 0 {
		fmt.Fprintf(f.w, "\n  %s\n", f.c(Bold, "Agents:"))
		for _, a := range agents {
			badge := f.StatusBadge(a.Status)
			fmt.Fprintf(f.w, "    %s  %s",
				f.c(Dim, "├─"),
				f.c(Bold, a.AgentID),
			)
			fmt.Fprintf(f.w, "  %s", badge)
			if a.CurrentStep != "" {
				fmt.Fprintf(f.w, "  %s", f.c(Dim, "("+a.CurrentStep+")"))
			}
			fmt.Fprintln(f.w)
		}
	}
	fmt.Fprintln(f.w)
}

// AgentEntry holds per-agent status for display.
type AgentEntry struct {
	AgentID     string
	Status      string
	CurrentStep string
}
