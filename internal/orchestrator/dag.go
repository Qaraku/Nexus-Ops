package orchestrator

import (
	"fmt"
	"time"

	"gopkg.in/yaml.v3"
)

// TaskType 表示工作流任务的确定性类型。
// 它与已注册的工具/执行器实现一一对应。
type TaskType string

const (
	TaskTypeShell       TaskType = "shell"
	TaskTypeLogAnalyzer TaskType = "log_analyzer"
	TaskTypeMetrics     TaskType = "metrics"
)

// TaskDef 是工作流中单个任务的用户侧定义。
// 它由 gRPC 提交的工作流 YAML 解析得到。
type TaskDef struct {
	ID        string         `yaml:"id"`
	Type      TaskType       `yaml:"type"`                 // 确定性任务类型（例如 "shell"）
	Payload   map[string]any `yaml:"payload,omitempty"`    // 任务的结构化输入
	Timeout   *time.Duration `yaml:"timeout,omitempty"`    // 可选的任务级超时覆盖
	DependsOn []string       `yaml:"depends_on,omitempty"` // 必须先完成的上游任务 ID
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
	if len(def.Tasks) == 0 {
		return nil, fmt.Errorf("orchestrator: workflow has no tasks")
	}

	dag := &DAG{Nodes: make(map[string]*DAGNode, len(def.Tasks))}

	// 第一遍：注册所有任务节点。
	for _, t := range def.Tasks {
		if t.ID == "" {
			return nil, fmt.Errorf("orchestrator: task missing id")
		}
		if t.Type == "" {
			return nil, fmt.Errorf("orchestrator: task %q missing type", t.ID)
		}
		if t.Timeout != nil && *t.Timeout <= 0 {
			return nil, fmt.Errorf("orchestrator: task %q has invalid timeout %s", t.ID, t.Timeout.String())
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
