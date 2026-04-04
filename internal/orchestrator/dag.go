package orchestrator

import (
	"fmt"
	"time"

	"gopkg.in/yaml.v3"
)

// TaskType is the deterministic kind of a workflow task.
// It maps 1:1 to a registered tool/executor implementation.
type TaskType string

const (
	TaskTypeShell       TaskType = "shell"
	TaskTypeLogAnalyzer TaskType = "log_analyzer"
	TaskTypeMetrics     TaskType = "metrics"
)

// TaskDef is the user-facing definition of a single task within a workflow.
// It is parsed from the workflow YAML submitted via gRPC.
type TaskDef struct {
	ID        string         `yaml:"id"`
	Type      TaskType       `yaml:"type"`                 // Deterministic task type (e.g. "shell")
	Payload   map[string]any `yaml:"payload,omitempty"`    // Structured input for the task
	Timeout   *time.Duration `yaml:"timeout,omitempty"`    // Optional per-task timeout override
	DependsOn []string       `yaml:"depends_on,omitempty"` // IDs of tasks that must complete first
}

// WorkflowDef is the top-level user-facing workflow definition.
type WorkflowDef struct {
	Name  string    `yaml:"name"`
	Tasks []TaskDef `yaml:"tasks"`
}

// DAGNode wraps a task definition with graph traversal metadata.
type DAGNode struct {
	Task     TaskDef
	InDegree int      // Number of unresolved upstream dependencies
	Children []string // IDs of downstream tasks to unblock on completion
}

// DAG is a directed acyclic graph of workflow tasks. It tracks the
// dependency structure and provides methods to determine which tasks
// are ready for execution.
type DAG struct {
	Nodes map[string]*DAGNode
}

// ParseWorkflow deserializes a YAML workflow definition and builds
// the corresponding DAG, validating that all dependency references
// are valid and that no cycles exist.
func ParseWorkflow(yamlData []byte) (*DAG, error) {
	var def WorkflowDef
	if err := yaml.Unmarshal(yamlData, &def); err != nil {
		return nil, fmt.Errorf("orchestrator: parse workflow YAML: %w", err)
	}
	if len(def.Tasks) == 0 {
		return nil, fmt.Errorf("orchestrator: workflow has no tasks")
	}

	dag := &DAG{Nodes: make(map[string]*DAGNode, len(def.Tasks))}

	// First pass: register all nodes.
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

	// Second pass: wire dependency edges and compute in-degrees.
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

	// Cycle detection via Kahn's algorithm (topological sort).
	if err := dag.detectCycle(); err != nil {
		return nil, err
	}

	return dag, nil
}

// Ready returns the IDs of all tasks whose dependencies have been
// fully resolved (in-degree == 0). These are safe to dispatch.
func (d *DAG) Ready() []string {
	var ready []string
	for id, node := range d.Nodes {
		if node.InDegree == 0 {
			ready = append(ready, id)
		}
	}
	return ready
}

// MarkDone marks a task as completed and decrements the in-degree of
// all its downstream dependents. Returns the list of newly unblocked
// task IDs that became ready as a result.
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

	// Remove the completed node from the graph.
	delete(d.Nodes, taskID)
	return unblocked, nil
}

// Done returns true when all tasks in the DAG have been completed.
func (d *DAG) Done() bool {
	return len(d.Nodes) == 0
}

// detectCycle uses Kahn's algorithm to verify that the graph is acyclic.
// If a topological ordering cannot be produced, the graph contains a cycle.
func (d *DAG) detectCycle() error {
	// Work on a copy of in-degrees so we don't mutate the real graph.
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
