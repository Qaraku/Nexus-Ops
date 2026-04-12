// Package shell 实现 Shell 工具。
// 该工具在受控环境中执行白名单命令，并强制施加超时限制。
package shell

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"strings"
	"time"

	"github.com/nexus-ops/nexus-ops/internal/tools"
)

// Input 是 shell 工具的 JSON 输入结构。
type Input struct {
	Command string `json:"command"` // 完整命令字符串，例如 "df -h"
}

// Output 是 shell 工具返回的 JSON 结果结构。
type Output struct {
	Command  string `json:"command"`
	Stdout   string `json:"stdout"`
	Stderr   string `json:"stderr"`
	ExitCode int    `json:"exit_code"`
}

// Executor 负责执行白名单命令并施加超时控制。
// 不在白名单中的命令会在触达操作系统前被拒绝。
type Executor struct {
	allowed map[string]struct{} // 允许执行的基础命令集合。
	timeout time.Duration       // 单次执行的最大墙钟时间。
}

// 编译期接口断言：确保 Executor 实现了 tools.Tool。
var _ tools.Tool = (*Executor)(nil)

// New 创建 Executor。
// allowedCmds 表示允许的基础命令名（如 "df"、"free"、"uptime"），
// timeout 用于限制每次调用的最长执行时间。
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

// Name 返回工具名。
func (e *Executor) Name() string { return "shell" }

// Description 返回工具描述。
func (e *Executor) Description() string {
	return "Executes allow-listed shell commands in a sandboxed environment"
}

// Execute 执行 shell 命令。
// 处理流程：解析输入 -> 校验白名单与注入风险 -> 带超时执行 -> 返回结构化结果。
func (e *Executor) Execute(ctx context.Context, input json.RawMessage) (json.RawMessage, error) {
	var in Input
	if err := json.Unmarshal(input, &in); err != nil {
		return nil, fmt.Errorf("shell: invalid input: %w", err)
	}

	if strings.TrimSpace(in.Command) == "" {
		return nil, fmt.Errorf("shell: empty command")
	}

	// 提取基础命令（首个 token）并进行白名单校验。
	base, err := parseBaseCommand(in.Command)
	if err != nil {
		return nil, fmt.Errorf("shell: %w", err)
	}

	if _, ok := e.allowed[base]; !ok {
		return nil, fmt.Errorf("shell: command %q is not in the allow-list", base)
	}

	// 拒绝明显的 shell 注入特征。
	if containsShellMeta(in.Command) {
		return nil, fmt.Errorf("shell: command contains disallowed shell metacharacters")
	}

	// 构建带超时的命令上下文。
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

	// 非零退出码并不直接视为工具执行失败，
	// 调用方可通过 exit_code 与 stderr 自行判断业务错误。
	// 仅当超时或上下文取消导致中断时返回 error。
	if runErr != nil && execCtx.Err() != nil {
		return result, fmt.Errorf("shell: command timed out after %s", e.timeout)
	}

	return result, nil
}

// parseBaseCommand 从命令字符串中提取基础命令名。
// 会剥离路径前缀（例如 "/usr/bin/df" -> "df"）。
func parseBaseCommand(command string) (string, error) {
	fields := strings.Fields(command)
	if len(fields) == 0 {
		return "", fmt.Errorf("empty command")
	}
	// 剥离路径前缀："/usr/bin/df" -> "df"
	parts := strings.Split(fields[0], "/")
	return parts[len(parts)-1], nil
}

// containsShellMeta 检查命令中是否包含高风险 shell 元字符。
// 命中则视为潜在注入风险。
func containsShellMeta(s string) bool {
	metas := []string{";", "&&", "||", "|", "`", "$(", "${", ">", "<", "\n"}
	for _, m := range metas {
		if strings.Contains(s, m) {
			return true
		}
	}
	return false
}
