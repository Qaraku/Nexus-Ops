// Package shell implements the ShellExecutor tool, which runs
// allow-listed shell commands in a sandboxed environment with
// timeout enforcement.
package shell

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"strings"
	"time"
)

// Input is the JSON schema the agent sends to the ShellExecutor.
type Input struct {
	Command string `json:"command"` // Full command string, e.g. "df -h"
}

// Output is the JSON result returned to the agent.
type Output struct {
	Command  string `json:"command"`
	Stdout   string `json:"stdout"`
	Stderr   string `json:"stderr"`
	ExitCode int    `json:"exit_code"`
}

// Executor runs allow-listed shell commands with timeout enforcement.
// Commands not on the allow-list are rejected before reaching the OS.
type Executor struct {
	allowed map[string]struct{} // Set of permitted base command names.
	timeout time.Duration       // Max wall-clock time per execution.
}

// New creates a ShellExecutor. allowedCmds is the list of permitted
// base command names (e.g. "df", "free", "uptime"). timeout caps
// per-invocation execution time.
func New(allowedCmds []string, timeout time.Duration) *Executor {
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	allowed := make(map[string]struct{}, len(allowedCmds))
	for _, cmd := range allowedCmds {
		allowed[cmd] = struct{}{}
	}
	return &Executor{allowed: allowed, timeout: timeout}
}

// Name implements tools.Tool.
func (e *Executor) Name() string { return "shell" }

// Description implements tools.Tool.
func (e *Executor) Description() string {
	return "Executes allow-listed shell commands in a sandboxed environment"
}

// Execute implements tools.Tool. It parses the JSON input, validates the
// command against the allow-list, and runs it with a timeout-bounded context.
func (e *Executor) Execute(ctx context.Context, input json.RawMessage) (json.RawMessage, error) {
	var in Input
	if err := json.Unmarshal(input, &in); err != nil {
		return nil, fmt.Errorf("shell: invalid input: %w", err)
	}

	if strings.TrimSpace(in.Command) == "" {
		return nil, fmt.Errorf("shell: empty command")
	}

	// Parse the base command (first token) and validate it against the allow-list.
	base, err := parseBaseCommand(in.Command)
	if err != nil {
		return nil, fmt.Errorf("shell: %w", err)
	}

	if _, ok := e.allowed[base]; !ok {
		return nil, fmt.Errorf("shell: command %q is not in the allow-list", base)
	}

	// Reject obvious shell injection attempts.
	if containsShellMeta(in.Command) {
		return nil, fmt.Errorf("shell: command contains disallowed shell metacharacters")
	}

	// Build the command with a timeout context.
	execCtx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()

	args := strings.Fields(in.Command)
	cmd := exec.CommandContext(execCtx, args[0], args[1:]...)

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	runErr := cmd.Run()

	out := Output{
		Command:  in.Command,
		Stdout:   stdout.String(),
		Stderr:   stderr.String(),
		ExitCode: cmd.ProcessState.ExitCode(),
	}

	result, _ := json.Marshal(out)

	// We still return a result even on non-zero exit codes so the agent
	// can reason about stderr. Only report an error if the command was
	// killed by timeout or a context cancellation.
	if runErr != nil && execCtx.Err() != nil {
		return result, fmt.Errorf("shell: command timed out after %s", e.timeout)
	}

	return result, nil
}

// parseBaseCommand extracts the base command name from a command string.
// It strips any path prefix (e.g. "/usr/bin/df" → "df").
func parseBaseCommand(command string) (string, error) {
	fields := strings.Fields(command)
	if len(fields) == 0 {
		return "", fmt.Errorf("empty command")
	}
	// Strip path prefix: "/usr/bin/df" → "df"
	parts := strings.Split(fields[0], "/")
	return parts[len(parts)-1], nil
}

// containsShellMeta returns true if the command string contains shell
// metacharacters that could be used for injection attacks.
func containsShellMeta(s string) bool {
	metas := []string{";", "&&", "||", "|", "`", "$(", "${", ">", "<", "\n"}
	for _, m := range metas {
		if strings.Contains(s, m) {
			return true
		}
	}
	return false
}
