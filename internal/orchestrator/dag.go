package orchestrator

import (
	"fmt"
	"strings"
	"time"

	"github.com/nexus-ops/nexus-ops/pkg/types"
	"gopkg.in/yaml.v3"
)

// TaskDef 是工作流中单个任务的用户侧定义。
// 它由 gRPC 提交的工作流 YAML 解析得到。
type TaskDef struct {
	ID        string             `yaml:"id"`
	Script    string             `yaml:"script"`               // 要执行的 shell 命令
	Timeout   *time.Duration     `yaml:"timeout,omitempty"`    // 可选的任务级超时覆盖
	DependsOn []string           `yaml:"depends_on,omitempty"` // 必须先完成的上游任务 ID
	Retry     *types.RetryPolicy `yaml:"retry,omitempty"`      // 未配置时绝不自动重试
	Executor  types.TaskExecutor `yaml:"executor,omitempty"`   // 留空时由 Engine 默认执行器解析并冻结
	Image     string             `yaml:"image,omitempty"`      // Docker executor 的任务级镜像覆盖
	// Runtime fields are injected by Engine after the attempt start gate. They
	// never come from YAML and let scripts implement their own idempotency key.
	WorkflowID string `yaml:"-"`
	AttemptID  string `yaml:"-"`
}

// WorkflowDef 是用户侧的工作流顶层定义。
type WorkflowDef struct {
	Name  string    `yaml:"name"`
	Tasks []TaskDef `yaml:"tasks"`
}

// DAGNode 将任务定义与图遍历元数据封装在一起。
type DAGNode struct {
	Task     TaskDef
	InDegree int      // 尚未解析完成的上游依赖数量
	Children []string // 当前任务完成后可解锁的下游任务 ID
}

// DAG 表示工作流任务的有向无环图。
// 它维护依赖关系，并提供判断哪些任务可执行的方法。
type DAG struct {
	Nodes map[string]*DAGNode
}

// ParseWorkflow 反序列化工作流 YAML 并构建对应 DAG。
// 该过程会校验依赖引用是否有效，以及图中是否存在环。
func ParseWorkflow(yamlData []byte) (*DAG, error) {
	var def WorkflowDef
	if err := yaml.Unmarshal(yamlData, &def); err != nil {
		return nil, fmt.Errorf("orchestrator: parse workflow YAML: %w", err)
	}
	return BuildDAG(def)
}

// BuildDAG 基于已解析的工作流定义构建并校验 DAG。
// 恢复流程使用持久化的规范化定义调用该函数，不依赖原进程中的 DAG 对象。
func BuildDAG(def WorkflowDef) (*DAG, error) {
	if len(def.Tasks) == 0 {
		return nil, fmt.Errorf("orchestrator: workflow has no tasks")
	}

	dag := &DAG{Nodes: make(map[string]*DAGNode, len(def.Tasks))}

	// 第一遍：注册所有任务节点。
	for _, t := range def.Tasks {
		if t.ID == "" {
			return nil, fmt.Errorf("orchestrator: task missing id")
		}
		if strings.TrimSpace(t.Script) == "" {
			return nil, fmt.Errorf("orchestrator: task %q missing script", t.ID)
		}
		if t.Timeout != nil && *t.Timeout <= 0 {
			return nil, fmt.Errorf("orchestrator: task %q has invalid timeout %s", t.ID, t.Timeout.String())
		}
		if err := validateRetryPolicy(t.ID, t.Retry); err != nil {
			return nil, err
		}
		if t.Executor != "" && t.Executor != types.TaskExecutorLocal && t.Executor != types.TaskExecutorDocker {
			return nil, fmt.Errorf("orchestrator: task %q has invalid executor %q", t.ID, t.Executor)
		}
		if t.Executor == types.TaskExecutorLocal && strings.TrimSpace(t.Image) != "" {
			return nil, fmt.Errorf("orchestrator: task %q image requires executor docker", t.ID)
		}
		if _, dup := dag.Nodes[t.ID]; dup {
			return nil, fmt.Errorf("orchestrator: duplicate task id %q", t.ID)
		}
		dag.Nodes[t.ID] = &DAGNode{Task: t}
	}

	// 第二遍：连接依赖边并计算入度。
	for _, t := range def.Tasks {
		for _, dep := range t.DependsOn {
			parent, ok := dag.Nodes[dep]
			if !ok {
				return nil, fmt.Errorf("orchestrator: task %q depends on unknown task %q", t.ID, dep)
			}
			parent.Children = append(parent.Children, t.ID)
			dag.Nodes[t.ID].InDegree++
		}
	}

	// 使用 Kahn 拓扑排序做环检测。
	if err := dag.detectCycle(); err != nil {
		return nil, err
	}

	return dag, nil
}

const (
	maxRetryAttempts = 100
	maxRetryBackoff  = 24 * time.Hour
	maxRetryFactor   = 10
)

// validateRetryPolicy 只接受任务作者明确授权且可解释的失败类别。取消、崩溃
// 丢失和持久化失败都意味着结果或副作用不确定，因而永远不能配置为自动重试。
func validateRetryPolicy(taskID string, policy *types.RetryPolicy) error {
	if policy == nil {
		return nil
	}
	if policy.MaxAttempts < 1 || policy.MaxAttempts > maxRetryAttempts {
		return fmt.Errorf("orchestrator: task %q retry max_attempts must be between 1 and %d", taskID, maxRetryAttempts)
	}
	if policy.InitialBackoff < 0 || policy.MaxBackoff < 0 || policy.InitialBackoff > maxRetryBackoff || policy.MaxBackoff > maxRetryBackoff {
		return fmt.Errorf("orchestrator: task %q retry backoff must be between 0 and %s", taskID, maxRetryBackoff)
	}
	if policy.Multiplier != 0 && (policy.Multiplier < 1 || policy.Multiplier > maxRetryFactor) {
		return fmt.Errorf("orchestrator: task %q retry multiplier must be between 1 and %d", taskID, maxRetryFactor)
	}
	if policy.Jitter < 0 || policy.Jitter > 1 {
		return fmt.Errorf("orchestrator: task %q retry jitter must be between 0 and 1", taskID)
	}
	if policy.MaxAttempts > 1 && (policy.InitialBackoff <= 0 || policy.InitialBackoff > maxRetryBackoff) {
		return fmt.Errorf("orchestrator: task %q retry initial_backoff must be between 1ns and %s", taskID, maxRetryBackoff)
	}
	if policy.MaxAttempts > 1 && (policy.MaxBackoff < policy.InitialBackoff || policy.MaxBackoff > maxRetryBackoff) {
		return fmt.Errorf("orchestrator: task %q retry max_backoff must be between initial_backoff and %s", taskID, maxRetryBackoff)
	}
	allowed := map[types.TaskFailureKind]bool{
		types.TaskFailureStart:       true,
		types.TaskFailureExitNonZero: true,
		types.TaskFailureTimeout:     true,
		types.TaskFailureExecution:   true,
	}
	if policy.MaxAttempts > 1 && len(policy.RetryOn) == 0 {
		return fmt.Errorf("orchestrator: task %q retry_on is required when max_attempts is greater than 1", taskID)
	}
	hasExitNonZero := false
	seenKinds := make(map[types.TaskFailureKind]bool, len(policy.RetryOn))
	for _, kind := range policy.RetryOn {
		if !allowed[kind] || seenKinds[kind] {
			return fmt.Errorf("orchestrator: task %q has invalid retry failure kind %q", taskID, kind)
		}
		seenKinds[kind] = true
		hasExitNonZero = hasExitNonZero || kind == types.TaskFailureExitNonZero
	}
	if len(policy.RetryExitCodes) > 0 && !hasExitNonZero {
		return fmt.Errorf("orchestrator: task %q retry_exit_codes requires EXIT_NON_ZERO in retry_on", taskID)
	}
	seenCodes := make(map[int]bool, len(policy.RetryExitCodes))
	for _, code := range policy.RetryExitCodes {
		if code < 1 || code > 255 || seenCodes[code] {
			return fmt.Errorf("orchestrator: task %q has invalid retry exit code %d", taskID, code)
		}
		seenCodes[code] = true
	}
	if policy.MaxAttempts > 1 && hasExitNonZero && len(policy.RetryExitCodes) == 0 {
		return fmt.Errorf("orchestrator: task %q EXIT_NON_ZERO retry requires retry_exit_codes", taskID)
	}
	return nil
}

// Ready 返回所有依赖已满足（入度为 0）的任务 ID。
// 这些任务可以安全下发执行。
func (d *DAG) Ready() []string {
	var ready []string
	for id, node := range d.Nodes {
		if node.InDegree == 0 {
			ready = append(ready, id)
		}
	}
	return ready
}

// MarkDone 将任务标记为完成，并递减其下游任务的入度。
// 返回因此被解锁、变为可执行的任务 ID 列表。
func (d *DAG) MarkDone(taskID string) ([]string, error) {
	node, ok := d.Nodes[taskID]
	if !ok {
		return nil, fmt.Errorf("orchestrator: unknown task %q", taskID)
	}

	var unblocked []string
	for _, childID := range node.Children {
		child := d.Nodes[childID]
		child.InDegree--
		if child.InDegree == 0 {
			unblocked = append(unblocked, childID)
		}
	}

	// 从图中移除已完成节点。
	delete(d.Nodes, taskID)
	return unblocked, nil
}

// Done 在 DAG 中所有任务都完成时返回 true。
func (d *DAG) Done() bool {
	return len(d.Nodes) == 0
}

// detectCycle 使用 Kahn 算法验证图是否无环。
// 若无法生成完整拓扑序，则说明图中存在环。
func (d *DAG) detectCycle() error {
	// 在入度副本上计算，避免污染真实图结构。
	inDeg := make(map[string]int, len(d.Nodes))
	for id, n := range d.Nodes {
		inDeg[id] = n.InDegree
	}

	queue := make([]string, 0)
	for id, deg := range inDeg {
		if deg == 0 {
			queue = append(queue, id)
		}
	}

	visited := 0
	for len(queue) > 0 {
		curr := queue[0]
		queue = queue[1:]
		visited++

		for _, childID := range d.Nodes[curr].Children {
			inDeg[childID]--
			if inDeg[childID] == 0 {
				queue = append(queue, childID)
			}
		}
	}

	if visited != len(d.Nodes) {
		return fmt.Errorf("orchestrator: workflow contains a dependency cycle")
	}
	return nil
}
