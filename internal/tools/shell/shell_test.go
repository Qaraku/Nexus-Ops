package shell

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestName(t *testing.T) {
	e := New(nil, 0)
	if e.Name() != "shell" {
		t.Fatalf("expected name 'shell', got %q", e.Name())
	}
}

func TestExecuteAllowed(t *testing.T) {
	e := New([]string{"echo"}, 5*time.Second)
	input, _ := json.Marshal(Input{Command: "echo hello world"})

	raw, err := e.Execute(context.Background(), input)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var out Output
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("unmarshal output: %v", err)
	}

	if out.ExitCode != 0 {
		t.Fatalf("expected exit code 0, got %d", out.ExitCode)
	}
	if strings.TrimSpace(out.Stdout) != "hello world" {
		t.Fatalf("expected stdout 'hello world', got %q", out.Stdout)
	}
}

func TestExecuteBlocked(t *testing.T) {
	e := New([]string{"echo"}, 5*time.Second)
	input, _ := json.Marshal(Input{Command: "rm -rf /"})

	_, err := e.Execute(context.Background(), input)
	if err == nil {
		t.Fatal("expected error for blocked command, got nil")
	}
	if !strings.Contains(err.Error(), "not in the allow-list") {
		t.Fatalf("expected allow-list error, got: %v", err)
	}
}

func TestExecuteEmptyCommand(t *testing.T) {
	e := New([]string{"echo"}, 5*time.Second)
	input, _ := json.Marshal(Input{Command: ""})

	_, err := e.Execute(context.Background(), input)
	if err == nil {
		t.Fatal("expected error for empty command")
	}
}

func TestExecuteShellInjection(t *testing.T) {
	e := New([]string{"echo"}, 5*time.Second)

	tests := []string{
		"echo hello; rm -rf /",
		"echo hello && cat /etc/passwd",
		"echo hello || true",
		"echo $(whoami)",
		"echo `id`",
		"echo hello > /tmp/evil",
	}

	for _, cmd := range tests {
		input, _ := json.Marshal(Input{Command: cmd})
		_, err := e.Execute(context.Background(), input)
		if err == nil {
			t.Errorf("expected error for injection %q, got nil", cmd)
		}
		if !strings.Contains(err.Error(), "metacharacters") {
			t.Errorf("expected metacharacter error for %q, got: %v", cmd, err)
		}
	}
}

func TestExecuteTimeout(t *testing.T) {
	e := New([]string{"sleep"}, 100*time.Millisecond)
	input, _ := json.Marshal(Input{Command: "sleep 10"})

	_, err := e.Execute(context.Background(), input)
	if err == nil {
		t.Fatal("expected timeout error")
	}
	if !strings.Contains(err.Error(), "timed out") {
		t.Fatalf("expected timeout error, got: %v", err)
	}
}

func TestExecuteNonZeroExit(t *testing.T) {
	e := New([]string{"ls"}, 5*time.Second)
	input, _ := json.Marshal(Input{Command: "ls /nonexistent_path_12345"})

	raw, err := e.Execute(context.Background(), input)
	// Non-zero exit is NOT an error — the caller sees stderr and exit_code.
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var out Output
	json.Unmarshal(raw, &out)
	if out.ExitCode == 0 {
		t.Fatal("expected non-zero exit code")
	}
}

func TestExecuteInvalidJSON(t *testing.T) {
	e := New([]string{"echo"}, 5*time.Second)

	_, err := e.Execute(context.Background(), []byte("{bad json"))
	if err == nil {
		t.Fatal("expected error for invalid JSON")
	}
}

func TestParseBaseCommand(t *testing.T) {
	tests := []struct {
		input string
		want  string
	}{
		{"df -h", "df"},
		{"/usr/bin/df -h", "df"},
		{"uptime", "uptime"},
	}
	for _, tt := range tests {
		got, err := parseBaseCommand(tt.input)
		if err != nil {
			t.Fatalf("parseBaseCommand(%q): %v", tt.input, err)
		}
		if got != tt.want {
			t.Errorf("parseBaseCommand(%q) = %q, want %q", tt.input, got, tt.want)
		}
	}
}
