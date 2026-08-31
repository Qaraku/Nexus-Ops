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

	steps := []string{"start", "tool", "finish", "error"}
	for _, step := range steps {
		ev := EventData{
			TaskID:    "task-1",
			Kind:      step,
			Content:   "test content for " + step,
			Timestamp: time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC),
		}
		result := f.RenderEvent(ev)
		if !strings.Contains(result, "task-1") {
			t.Errorf("step %s: missing task ID", step)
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
		TaskID:    "task-2",
		Kind:      "tool",
		Content:   "executing shell",
		ToolCall:  "shell",
		Timestamp: time.Now(),
	}
	result := f.RenderEvent(ev)
	if !strings.Contains(result, "shell") {
		t.Error("missing tool call in output")
	}
}

func TestRenderEvent_IncludesAttemptIDWhenPresent(t *testing.T) {
	var buf bytes.Buffer
	f := NewFormatter(&buf, true)
	result := f.RenderEvent(EventData{TaskID: "task-2", AttemptID: "att-4", Kind: "start", Content: "run", Timestamp: time.Now()})
	if !strings.Contains(result, "attempt att-4") {
		t.Fatalf("rendered event %q does not identify its attempt", result)
	}
}

func TestRenderEvent_LongContent(t *testing.T) {
	var buf bytes.Buffer
	f := NewFormatter(&buf, false)

	longContent := strings.Repeat("x", 500)
	ev := EventData{
		TaskID:    "task-3",
		Kind:      "finish",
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
		TaskID:    "task-4",
		Kind:      "start",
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
		{"SUCCEEDED", "SUCCEEDED"},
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

func TestTaskColorStability(t *testing.T) {
	var buf bytes.Buffer
	f := NewFormatter(&buf, false)

	c1 := f.taskColor("task-a")
	c2 := f.taskColor("task-a")
	if c1 != c2 {
		t.Error("same task got different colors")
	}

	c3 := f.taskColor("task-b")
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

func TestFormat_WorkflowCancelResult(t *testing.T) {
	var buf bytes.Buffer
	f := NewFormatter(&buf, true)
	f.WorkflowCancelResult("wf-123", "SUCCEEDED")
	out := buf.String()
	for _, want := range []string{"Workflow Cancel Result", "wf-123", "SUCCEEDED"} {
		if !strings.Contains(out, want) {
			t.Fatalf("cancel output missing %q: %s", want, out)
		}
	}
}

func TestFormat_WorkflowStatus(t *testing.T) {
	var buf bytes.Buffer
	f := NewFormatter(&buf, true)
	tasks := []TaskEntry{
		{TaskID: "task-1", Status: "RUNNING", CurrentStep: "tool"},
		{TaskID: "task-2", Status: "SUCCEEDED"},
	}
	f.WorkflowStatus("wf-456", "RUNNING", tasks, false)
	out := buf.String()
	if !strings.Contains(out, "wf-456") {
		t.Error("missing workflow ID")
	}
	if !strings.Contains(out, "task-1") || !strings.Contains(out, "task-2") {
		t.Error("missing task entries")
	}
}

func TestFormat_WorkflowStatus_RawOutput(t *testing.T) {
	var buf bytes.Buffer
	f := NewFormatter(&buf, true)
	tasks := []TaskEntry{
		{
			TaskID:      "task-raw",
			Status:      "SUCCEEDED",
			CurrentStep: "finish",
			Output:      "line1\nline2\n",
			Error:       "err-line1\nerr-line2\n",
		},
	}

	f.WorkflowStatus("wf-raw", "SUCCEEDED", tasks, true)
	out := buf.String()

	if !strings.Contains(out, "output (raw):") {
		t.Error("raw output label not found")
	}
	if !strings.Contains(out, "error (raw):") {
		t.Error("raw error label not found")
	}
	if !strings.Contains(out, "line1") || !strings.Contains(out, "line2") {
		t.Error("raw output lines not found")
	}
	if !strings.Contains(out, "err-line1") || !strings.Contains(out, "err-line2") {
		t.Error("raw error lines not found")
	}
}

func TestFormat_WorkflowStatus_SummaryOutputTruncates(t *testing.T) {
	var buf bytes.Buffer
	f := NewFormatter(&buf, true)
	longOutput := strings.Repeat("x", 300)
	tasks := []TaskEntry{{TaskID: "task-long", Status: "SUCCEEDED", Output: longOutput}}

	f.WorkflowStatus("wf-long", "SUCCEEDED", tasks, false)
	out := buf.String()

	if !strings.Contains(out, "output:") {
		t.Error("summary output label not found")
	}
	if !strings.Contains(out, "...") {
		t.Error("expected summary mode to truncate long output")
	}
}

func TestFormat_TaskAttemptsIncludesRecoveryEvidence(t *testing.T) {
	var buf bytes.Buffer
	f := NewFormatter(&buf, true)
	f.TaskAttempts("wf-1", "migrate", []AttemptEntry{{
		AttemptID: "att-1", AttemptNumber: 1, Status: "LOST", FailureKind: "LOST",
		RecoveryReason: "recovery: previous Engine exited after launch was authorized",
	}}, false)
	out := buf.String()
	for _, want := range []string{"wf-1", "migrate", "Attempt #1", "LOST", "att-1", "recovery reason"} {
		if !strings.Contains(out, want) {
			t.Fatalf("attempt output missing %q: %s", want, out)
		}
	}
}

func TestFormat_TaskAttemptLogsIncludesCursor(t *testing.T) {
	var buf bytes.Buffer
	f := NewFormatter(&buf, true)
	f.TaskAttemptLogs("att-1", AttemptLogPage{
		Logs:       []AttemptLogEntry{{ID: 7, Kind: "stdout", Content: "side effect complete"}},
		NextCursor: "300:7",
	})
	out := buf.String()
	for _, want := range []string{"att-1", "stdout", "side effect complete", "300:7"} {
		if !strings.Contains(out, want) {
			t.Fatalf("log output missing %q: %s", want, out)
		}
	}
}

func TestFormat_WorkflowList(t *testing.T) {
	var buf bytes.Buffer
	f := NewFormatter(&buf, true)

	workflows := []WorkflowListEntry{
		{WorkflowID: "wf-2", Status: "RUNNING", SubmittedAt: time.Unix(1713002000, 0).UTC()},
		{WorkflowID: "wf-1", Status: "SUCCEEDED", SubmittedAt: time.Unix(1713001000, 0).UTC()},
	}

	f.WorkflowList(workflows)
	out := buf.String()

	if !strings.Contains(out, "Workflow List") {
		t.Fatal("missing list header")
	}
	if !strings.Contains(out, "wf-2") || !strings.Contains(out, "wf-1") {
		t.Fatal("missing workflow IDs")
	}
	if !strings.Contains(out, "RUNNING") || !strings.Contains(out, "SUCCEEDED") {
		t.Fatal("missing workflow status badges")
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
		TaskID:    "task-5",
		Kind:      "custom_step",
		Content:   "custom action",
		Timestamp: time.Now(),
	}
	result := f.RenderEvent(ev)
	if !strings.Contains(result, "CUSTOM_STEP") {
		t.Error("unknown step should be uppercased in output")
	}
}
