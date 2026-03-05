package cli

import (
	"bytes"
	"strings"
	"testing"
	"time"
)

func TestNewFormatter(t *testing.T) {
	var buf bytes.Buffer
	f := NewFormatter(&buf, false)
	if f == nil {
		t.Fatal("expected non-nil formatter")
	}
	if f.noColor {
		t.Error("expected noColor=false")
	}
}

func TestRenderEvent_AllSteps(t *testing.T) {
	var buf bytes.Buffer
	f := NewFormatter(&buf, false)

	steps := []string{"observe", "think", "act", "reflect"}
	for _, step := range steps {
		ev := EventData{
			AgentID:   "agent-1",
			Step:      step,
			Content:   "test content for " + step,
			Timestamp: time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC),
		}
		result := f.RenderEvent(ev)
		if !strings.Contains(result, "agent-1") {
			t.Errorf("step %s: missing agent ID", step)
		}
		if !strings.Contains(result, "test content for "+step) {
			t.Errorf("step %s: missing content", step)
		}
		if !strings.Contains(result, "12:00:00.000") {
			t.Errorf("step %s: missing timestamp", step)
		}
	}
}

func TestRenderEvent_ToolCall(t *testing.T) {
	var buf bytes.Buffer
	f := NewFormatter(&buf, false)

	ev := EventData{
		AgentID:   "agent-2",
		Step:      "act",
		Content:   "executing shell",
		ToolCall:  "shell",
		Timestamp: time.Now(),
	}
	result := f.RenderEvent(ev)
	if !strings.Contains(result, "shell") {
		t.Error("missing tool call in output")
	}
}

func TestRenderEvent_LongContent(t *testing.T) {
	var buf bytes.Buffer
	f := NewFormatter(&buf, false)

	longContent := strings.Repeat("x", 500)
	ev := EventData{
		AgentID:   "agent-3",
		Step:      "reflect",
		Content:   longContent,
		Timestamp: time.Now(),
	}
	result := f.RenderEvent(ev)
	if strings.Contains(result, strings.Repeat("x", 400)) {
		t.Error("content should be truncated")
	}
	if !strings.Contains(result, "...") {
		t.Error("truncated content should end with ...")
	}
}

func TestRenderEvent_NoColor(t *testing.T) {
	var buf bytes.Buffer
	f := NewFormatter(&buf, true)

	ev := EventData{
		AgentID:   "agent-4",
		Step:      "think",
		Content:   "thinking",
		Timestamp: time.Now(),
	}
	result := f.RenderEvent(ev)
	if strings.Contains(result, "\033[") {
		t.Error("noColor=true but ANSI codes found in output")
	}
}

func TestHeader(t *testing.T) {
	var buf bytes.Buffer
	f := NewFormatter(&buf, true)
	f.Header("Test Header")
	out := buf.String()
	if !strings.Contains(out, "Test Header") {
		t.Error("header missing title")
	}
}

func TestSuccessAndError(t *testing.T) {
	var buf bytes.Buffer
	f := NewFormatter(&buf, true)

	f.Success("it worked")
	f.Error("it broke")

	out := buf.String()
	if !strings.Contains(out, "it worked") {
		t.Error("missing success message")
	}
	if !strings.Contains(out, "it broke") {
		t.Error("missing error message")
	}
}

func TestStatusBadge(t *testing.T) {
	var buf bytes.Buffer
	f := NewFormatter(&buf, true)

	tests := []struct {
		status string
		want   string
	}{
		{"COMPLETED", "COMPLETED"},
		{"RUNNING", "RUNNING"},
		{"PENDING", "PENDING"},
		{"FAILED", "FAILED"},
		{"CANCELLED", "CANCELLED"},
		{"UNKNOWN", "UNKNOWN"},
	}
	for _, tt := range tests {
		badge := f.StatusBadge(tt.status)
		if !strings.Contains(badge, tt.want) {
			t.Errorf("StatusBadge(%q) = %q, want to contain %q", tt.status, badge, tt.want)
		}
	}
}

func TestAgentColorStability(t *testing.T) {
	var buf bytes.Buffer
	f := NewFormatter(&buf, false)

	c1 := f.agentColor("agent-a")
	c2 := f.agentColor("agent-a")
	if c1 != c2 {
		t.Error("same agent got different colors")
	}

	c3 := f.agentColor("agent-b")
	_ = c3
}

func TestFormat_WorkflowSubmitted(t *testing.T) {
	var buf bytes.Buffer
	f := NewFormatter(&buf, true)
	f.WorkflowSubmitted("wf-123", "PENDING")
	out := buf.String()
	if !strings.Contains(out, "wf-123") {
		t.Error("missing workflow ID")
	}
	if !strings.Contains(out, "PENDING") {
		t.Error("missing status")
	}
}

func TestFormat_WorkflowStatus(t *testing.T) {
	var buf bytes.Buffer
	f := NewFormatter(&buf, true)
	agents := []AgentEntry{
		{AgentID: "sre-1", Status: "RUNNING", CurrentStep: "act"},
		{AgentID: "sre-2", Status: "COMPLETED"},
	}
	f.WorkflowStatus("wf-456", "RUNNING", agents)
	out := buf.String()
	if !strings.Contains(out, "wf-456") {
		t.Error("missing workflow ID")
	}
	if !strings.Contains(out, "sre-1") || !strings.Contains(out, "sre-2") {
		t.Error("missing agent entries")
	}
}

func TestStreamHeaderAndFooter(t *testing.T) {
	var buf bytes.Buffer
	f := NewFormatter(&buf, true)
	f.StreamHeader("wf-789")
	f.StreamFooter(42)
	out := buf.String()
	if !strings.Contains(out, "wf-789") {
		t.Error("missing workflow ID in stream header")
	}
	if !strings.Contains(out, "42") {
		t.Error("missing event count in footer")
	}
}

func TestInfo(t *testing.T) {
	var buf bytes.Buffer
	f := NewFormatter(&buf, true)
	f.Info("Key", "Value")
	out := buf.String()
	if !strings.Contains(out, "Key") || !strings.Contains(out, "Value") {
		t.Error("missing key/value in info output")
	}
}

func TestRenderEvent_UnknownStep(t *testing.T) {
	var buf bytes.Buffer
	f := NewFormatter(&buf, false)
	ev := EventData{
		AgentID:   "agent-5",
		Step:      "custom_step",
		Content:   "custom action",
		Timestamp: time.Now(),
	}
	result := f.RenderEvent(ev)
	if !strings.Contains(result, "CUSTOM_STEP") {
		t.Error("unknown step should be uppercased in output")
	}
}
