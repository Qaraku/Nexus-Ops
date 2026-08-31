// Package executor 提供流式命令沙盒执行能力。
//
// CmdExecutor 通过 Linux 进程组隔离、异步管道 I/O、责任链 Hook 模式，
// 为工作流引擎提供高可用的底层 Bash 执行沙盒。
// 设计目标：杜绝孤儿进程、实时流式输出、插件化安全策略。
package executor

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/nexus-ops/nexus-ops/internal/orchestrator"
	"github.com/nexus-ops/nexus-ops/pkg/types"
)

// Executor 是调度器和引擎依赖的最小执行接口。
// 该接口便于在测试中做 Mock，也便于后续替换具体实现。
type Executor interface {
	Execute(ctx context.Context, task orchestrator.TaskDef, execution orchestrator.ExecutionContext, events chan<- types.ExecutionEvent) types.TaskResult
}

// Options controls bounded in-memory result capture. Execution events remain
// streamed; Engine separately limits their durable per-attempt storage.
type Options struct {
	MaxCapturedOutputBytes int
}

// DefaultMaxCapturedOutputBytes prevents a verbose command from retaining an
// unbounded stdout copy in the Engine process.
const DefaultMaxCapturedOutputBytes = 1 << 20

// Hook 是命令执行前的安全拦截中间件。
// 返回非 nil error 时，命令会在 exec.Start 前被拒绝，
// 错误信息将作为 TaskResult.Error 回传给调度器。
//
// 设计意图（责任链模式 / Chain of Responsibility）:
//
//	将白名单校验、注入检测、资源限制等安全策略从 Execute 主逻辑中剥离。
//	新增安全规则只需实现 Hook 签名并 Use() 注册，零侵入原有执行流，
//	严格满足开闭原则（OCP）。
type Hook func(ctx context.Context, cmd string) error

// CmdExecutor 是面向 DevOps 工作流的流式 Bash 命令执行器。
// 它通过进程组隔离、异步管道 I/O、责任链 Hook 实现受控执行；这不是安全沙盒。
// 取消只保证终止仍在该进程组内的普通子/孙进程；主动 daemonize 或 setsid 后
// 脱离进程组的恶意任务不在本执行器的收敛保证范围内。
type CmdExecutor struct {
	id                     string
	hooks                  []Hook
	logger                 *slog.Logger
	maxCapturedOutputBytes int
}

const defaultCommandPath = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"

// shellPath keeps host-local execution usable for service processes started
// with a minimal environment. exec.Command's PATH lookup happens before the
// child environment is applied, so an empty PATH would otherwise reject bash
// even when it is installed at the standard Linux locations.
func shellPath() string {
	if path, err := exec.LookPath("bash"); err == nil {
		return path
	}
	for _, path := range []string{"/usr/bin/bash", "/bin/bash"} {
		if info, err := os.Stat(path); err == nil && !info.IsDir() {
			return path
		}
	}
	return "bash"
}

func childProcessEnv(taskEnv map[string]string, taskID string, execution orchestrator.ExecutionContext) []string {
	env := make(map[string]string, len(os.Environ())+len(taskEnv)+3)
	for _, item := range os.Environ() {
		key, value, ok := strings.Cut(item, "=")
		if ok {
			env[key] = value
		}
	}
	if env["PATH"] == "" {
		env["PATH"] = defaultCommandPath
	}
	for key, value := range taskEnv {
		env[key] = value
	}
	for key, value := range executionIdentityEnv(taskID, execution) {
		env[key] = value
	}
	return sortedEnvEntries(env)
}

func taskExecutionEnv(taskEnv map[string]string, taskID string, execution orchestrator.ExecutionContext) []string {
	env := make(map[string]string, len(taskEnv)+3)
	for key, value := range taskEnv {
		env[key] = value
	}
	for key, value := range executionIdentityEnv(taskID, execution) {
		env[key] = value
	}
	return sortedEnvEntries(env)
}

func executionIdentityEnv(taskID string, execution orchestrator.ExecutionContext) map[string]string {
	return map[string]string{
		orchestrator.EnvWorkflowID: execution.WorkflowID,
		orchestrator.EnvTaskID:     taskID,
		orchestrator.EnvAttemptID:  execution.AttemptID,
	}
}

func sortedEnvEntries(env map[string]string) []string {
	keys := make([]string, 0, len(env))
	for key := range env {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	entries := make([]string, 0, len(keys))
	for _, key := range keys {
		entries = append(entries, key+"="+env[key])
	}
	return entries
}

// New 创建流式命令执行器。
// id 通常设为任务 ID，用于日志关联与链路追踪。
// logger 为 nil 时回退到 slog.Default()。
func New(id string, logger *slog.Logger) *CmdExecutor {
	return NewWithOptions(id, logger, Options{})
}

// NewWithOptions creates a local command executor with bounded result output.
func NewWithOptions(id string, logger *slog.Logger, options Options) *CmdExecutor {
	if logger == nil {
		logger = slog.Default()
	}
	if options.MaxCapturedOutputBytes <= 0 {
		options.MaxCapturedOutputBytes = DefaultMaxCapturedOutputBytes
	}
	return &CmdExecutor{
		id:                     id,
		logger:                 logger.With("executor", id),
		maxCapturedOutputBytes: options.MaxCapturedOutputBytes,
	}
}

// Use 注册一个安全拦截 Hook。
// Hook 按注册顺序执行（先注册先检查），适合在服务启动阶段集中装配。
func (e *CmdExecutor) Use(h Hook) {
	e.hooks = append(e.hooks, h)
}

// Execute 流式执行 Bash 命令，实时回传 stdout/stderr 事件。
//
// 入参:
//
//	task.Script — 要执行的 shell 命令字符串（必填）
//
// === 底层原理与设计考量 ===
//
//  1. 进程组隔离（Process Group，Linux kernel feature）
//     SysProcAttr.Setpgid=true 使子进程及其 fork 后代共享同一进程组，
//     PGID == 子进程 PID。销毁时 syscall.Kill(-pgid, SIGKILL) 利用
//     负 PID 语义向整棵进程树广播信号，内核级原子清理。
//     对比逐进程 kill：后者无法保证清理顺序，孤儿进程可能被 init(PID 1)
//     接管后继续运行。进程组级 kill 是 Linux 上杜绝孤儿进程的唯一可靠手段。
//
//  2. 异步管道 I/O（Streaming via Pipe）
//     cmd.StdoutPipe/StderrPipe 创建 OS 管道，pipe reader 在独立 goroutine
//     中以 bufio.Scanner 逐行消费。每行封装为 ExecutionEvent 实时写入
//     events 通道（非阻塞 select，消费者慢时丢弃事件优先保证执行活性）。
//     管道是 OS 级 FIFO：子进程 write(2) → 内核 pipe buffer → reader read(2)，
//     当 reader 消费慢于 writer 时，内核 pipe buffer 填满后自动阻塞 write(2)，
//     形成从终端到 OS 的无额外组件参与的天然背压。
//
//  3. 责任链 Hook（Chain of Responsibility）
//     在 exec.Start 前遍历所有 Hook，任一返回 error 即中止执行。
//     这比 if-else 或 switch 分支更灵活的在于：安全策略是完全可插拔的——
//     新增/删除/重排 Hook 不触及 Execute 方法本体。
//
//  4. Context 级联取消
//     父 ctx 取消/超时时 kill(-pgid, SIGKILL) → cmd.Wait() 回收内核资源
//     → wg.Wait() 排空管道残留行 → 返回超时错误。
func (e *CmdExecutor) Execute(ctx context.Context, task orchestrator.TaskDef, execution orchestrator.ExecutionContext, events chan<- types.ExecutionEvent) types.TaskResult {
	t0 := time.Now()
	tid := task.ID
	failBeforeStart := func(message string, kind types.TaskFailureKind) types.TaskResult {
		e.emit(events, tid, execution.AttemptID, "error", message)
		return e.failure(t0, tid, "", message, kind)
	}

	// 快速失败：context 已过期
	if err := ctx.Err(); err != nil {
		return failBeforeStart(err.Error(), failureKindForContext(err))
	}

	cmdStr := task.Script
	if cmdStr == "" {
		return failBeforeStart("executor: task.Script is required", types.TaskFailureStart)
	}

	// 责任链：遍历所有安全拦截 Hook
	for _, h := range e.hooks {
		if err := h(ctx, cmdStr); err != nil {
			e.emit(events, tid, execution.AttemptID, "error", fmt.Sprintf("hook rejected: %v", err))
			return e.failure(t0, tid, "", err.Error(), types.TaskFailureStart)
		}
	}

	// 再次检查 context——Hook 链可能耗时
	if err := ctx.Err(); err != nil {
		return failBeforeStart(err.Error(), failureKindForContext(err))
	}

	// 通过 bash -c 执行的原因：
	//   用户提交的 YAML workflow 中 Script 字段包含完整的 shell 命令行
	//   （可能含管道 |、重定向 > 2>&1 等 bash 语法），这些语法特性必须
	//   由 shell 解释器解析，exec 直接执行无法处理。
	//   安全前提：Hook 链中应包含注入检测规则以过滤恶意元字符。
	cmd := exec.Command(shellPath(), "-c", cmdStr)
	cmd.Dir = task.WorkingDir
	cmd.Env = childProcessEnv(task.Env, task.ID, execution)

	// Setpgid=true：子进程成为新进程组的 leader，PGID == 子进程 PID。
	// 此举确保 cmd.Start() 后，该进程及其 fork() 出的所有子进程（如
	// bash -c "grep ... | awk ..." 中的 grep、awk）均归属同一 PGID。
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return failBeforeStart(fmt.Sprintf("stdout pipe: %v", err), types.TaskFailureStart)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return failBeforeStart(fmt.Sprintf("stderr pipe: %v", err), types.TaskFailureStart)
	}

	if err := cmd.Start(); err != nil {
		return failBeforeStart(fmt.Sprintf("exec: %v", err), types.TaskFailureStart)
	}
	startedAt := time.Now().UTC()

	// PGID 必须在 Start() 之后获取——此时内核已分配 PID。
	pgid := cmd.Process.Pid
	e.logger.Info("cmd started", "task", tid, "pgid", pgid, "cmd", cmdStr)
	e.emit(events, tid, execution.AttemptID, "start", cmdStr)

	// 管道读取 goroutine：每个 pipe 一个 reader，独立消费互不阻塞。
	// 只有 stdout 的有限前缀保存在 TaskResult；stderr 始终只通过事件流
	// 输出，避免高输出命令在 Engine 进程内累积无界内存。
	var (
		mu              sync.Mutex
		outBuf          bytes.Buffer
		outputTruncated bool
		wg              sync.WaitGroup
	)
	wg.Add(2)
	readPipe := func(r io.ReadCloser, stream types.ExecutionEventKind, captureOutput bool) {
		defer wg.Done()
		defer r.Close()
		sc := bufio.NewScanner(r)
		// 64KB 初始缓冲 / 1MB 上限：防止单行超大输出撑爆内存。
		sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
		for sc.Scan() {
			txt := sc.Text()
			e.emit(events, tid, execution.AttemptID, stream, txt)
			if captureOutput {
				mu.Lock()
				if appendBoundedOutput(&outBuf, e.maxCapturedOutputBytes, txt+"\n") {
					outputTruncated = true
				}
				mu.Unlock()
			}
		}
	}
	go readPipe(stdout, "stdout", true)
	go readPipe(stderr, "stderr", false)

	// cmd.Wait() 必须调用以回收内核资源（否则产生僵尸进程）。
	// 放入 goroutine 避免阻塞主 select 循环。
	procDone := make(chan error, 1)
	go func() { procDone <- cmd.Wait() }()

	select {
	case <-ctx.Done():
		// 上下文取消——杀死整个进程组。
		// syscall.Kill 的 pid 参数语义：
		//   pid > 0  → 发送给指定进程
		//   pid == 0 → 发送给当前进程组所有成员
		//   pid < 0  → 发送给进程组 |pid| 的所有成员 ← 此处使用
		// -pgid 确保 bash 及其管道中的所有子进程同时收到 SIGKILL，
		// 避免部分进程残留。
		if err := syscall.Kill(-pgid, syscall.SIGKILL); err != nil {
			e.logger.Warn("kill pg failed", "pgid", pgid, "err", err)
		}
		<-procDone // 等待 Wait() 回收僵尸
		wg.Wait()  // 排空管道残留数据
		e.emit(events, tid, execution.AttemptID, "error", "cancelled: "+ctx.Err().Error())
		result := e.failure(t0, tid, capturedOutput(outBuf.String(), outputTruncated, e.maxCapturedOutputBytes), ctx.Err().Error(), failureKindForContext(ctx.Err()))
		result.ExitSignal = syscall.SIGKILL.String()
		return withStartedAt(result, startedAt)

	case waitErr := <-procDone:
		// 进程正常退出——等待管道 reader 排空最后几行输出。
		wg.Wait()
		if waitErr != nil {
			// 非零退出码或系统级错误（如 OOM killer）。
			e.emit(events, tid, execution.AttemptID, "error", waitErr.Error())
			result := e.failure(t0, tid, capturedOutput(outBuf.String(), outputTruncated, e.maxCapturedOutputBytes), waitErr.Error(), types.TaskFailureExecution)
			var exitErr *exec.ExitError
			if errors.As(waitErr, &exitErr) {
				result.FailureKind = types.TaskFailureExitNonZero
				if waitStatus, ok := exitErr.Sys().(syscall.WaitStatus); ok {
					if code := waitStatus.ExitStatus(); code >= 0 {
						result.ExitCode = &code
					}
					if signal := waitStatus.Signal(); signal > 0 {
						result.ExitSignal = signal.String()
					}
				}
			}
			return withStartedAt(result, startedAt)
		}
		e.emit(events, tid, execution.AttemptID, "finish", "exit 0")
		return withStartedAt(e.res(t0, tid, true, capturedOutput(outBuf.String(), outputTruncated, e.maxCapturedOutputBytes), ""), startedAt)
	}
}

// emit sends lifecycle events reliably while keeping stdout/stderr best-effort.
// A full output queue must not block a noisy process, but start/error/finish are
// execution boundaries and must reach the Engine before Execute returns.
func (e *CmdExecutor) emit(events chan<- types.ExecutionEvent, taskID, attemptID string, kind types.ExecutionEventKind, content string) {
	emitExecutionEvent(events, taskID, attemptID, kind, content)
}

func emitExecutionEvent(events chan<- types.ExecutionEvent, taskID, attemptID string, kind types.ExecutionEventKind, content string) {
	if events == nil {
		return
	}
	ev := types.ExecutionEvent{
		TaskID:    taskID,
		AttemptID: attemptID,
		Kind:      kind,
		Content:   content,
		Timestamp: time.Now(),
	}
	if kind == types.ExecutionEventKindStdout || kind == types.ExecutionEventKindStderr {
		select {
		case events <- ev:
		default:
		}
		return
	}
	events <- ev
}

// appendBoundedOutput appends until limit and reports whether any bytes were
// omitted. The caller serializes access because stdout is read in a goroutine.
func appendBoundedOutput(buffer *bytes.Buffer, limit int, content string) bool {
	if limit <= 0 {
		return true
	}
	remaining := limit - buffer.Len()
	if remaining <= 0 {
		return true
	}
	if len(content) <= remaining {
		buffer.WriteString(content)
		return false
	}
	buffer.WriteString(content[:remaining])
	return true
}

func capturedOutput(output string, truncated bool, limit int) string {
	if !truncated {
		return output
	}
	return fmt.Sprintf("%s\n[stdout capture truncated at %d bytes]\n", output, limit)
}

// res 构造 TaskResult。消除 Execute 方法中的重复 result 构造样板。
func (e *CmdExecutor) res(start time.Time, taskID string, ok bool, output, errMsg string) types.TaskResult {
	return types.TaskResult{
		ExecutorID: e.id,
		TaskID:     taskID,
		Success:    ok,
		Output:     output,
		Error:      errMsg,
		Duration:   time.Since(start),
	}
}

func (e *CmdExecutor) failure(start time.Time, taskID, output, errMsg string, kind types.TaskFailureKind) types.TaskResult {
	result := e.res(start, taskID, false, output, errMsg)
	result.FailureKind = kind
	return result
}

func withStartedAt(result types.TaskResult, startedAt time.Time) types.TaskResult {
	ts := startedAt.UTC()
	result.StartedAt = &ts
	return result
}

func failureKindForContext(err error) types.TaskFailureKind {
	if errors.Is(err, context.DeadlineExceeded) {
		return types.TaskFailureTimeout
	}
	return types.TaskFailureCancelled
}

// 编译期接口断言：确保 CmdExecutor 实现了 Executor 接口。
var _ Executor = (*CmdExecutor)(nil)
