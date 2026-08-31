package orchestrator

import (
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/nexus-ops/nexus-ops/pkg/types"
	"gopkg.in/yaml.v3"
)

// TaskDef is one user-defined workflow task parsed from the submitted definition.
type TaskDef struct {
	ID         string             `yaml:"id"`
	WorkingDir string             `yaml:"working_dir,omitempty"` // Local host path or Docker container path.
	Env        map[string]string  `yaml:"env,omitempty"`         // Task-local child process environment overrides.
	Script     string             `yaml:"script"`                // Shell command to execute.
	Timeout    *time.Duration     `yaml:"timeout,omitempty"`     // Optional task-level timeout override.
	DependsOn  []string           `yaml:"depends_on,omitempty"`  // Upstream task IDs that must finish first.
	Retry      *types.RetryPolicy `yaml:"retry,omitempty"`       // Automatic retry is disabled when omitted.
	Executor   types.TaskExecutor `yaml:"executor,omitempty"`    // Resolved and frozen before persistence when omitted.
	Image      string             `yaml:"image,omitempty"`       // Optional Docker image override.
}

const (
	EnvWorkflowID = "NEXUSOPS_WORKFLOW_ID"
	EnvTaskID     = "NEXUSOPS_TASK_ID"
	EnvAttemptID  = "NEXUSOPS_ATTEMPT_ID"
)

var reservedExecutionEnv = map[string]struct{}{
	EnvWorkflowID: {},
	EnvTaskID:     {},
	EnvAttemptID:  {},
}

const maxWorkingDirCharacters = 4096

// WorkflowDef is the top-level user workflow definition.
type WorkflowDef struct {
	Name  string    `yaml:"name"`
	Tasks []TaskDef `yaml:"tasks"`
}

// DAGNode combines a task definition with mutable dependency metadata.
type DAGNode struct {
	Task     TaskDef
	InDegree int      // Number of unfinished upstream dependencies.
	Children []string // Downstream task IDs that may unlock after completion.
}

// DAG is mutable dependency state for one workflow run. MarkDone removes
// completed nodes, so a DAG instance is consumed as scheduling progresses.
type DAG struct {
	Nodes map[string]*DAGNode
}

// ParseWorkflow decodes workflow YAML, validates it, and builds a DAG.
func ParseWorkflow(yamlData []byte) (*DAG, error) {
	var def WorkflowDef
	if err := yaml.Unmarshal(yamlData, &def); err != nil {
		return nil, fmt.Errorf("orchestrator: parse workflow YAML: %w", err)
	}
	return BuildDAG(def)
}

// BuildDAG validates a parsed workflow definition and constructs fresh mutable
// DAG state. Recovery can rebuild it from the persisted normalized definition.
func BuildDAG(def WorkflowDef) (*DAG, error) {
	if len(def.Tasks) == 0 {
		return nil, fmt.Errorf("orchestrator: workflow has no tasks")
	}

	dag := &DAG{Nodes: make(map[string]*DAGNode, len(def.Tasks))}

	// First pass: register every task node.
	for _, t := range def.Tasks {
		if t.ID == "" {
			return nil, fmt.Errorf("orchestrator: task missing id")
		}
		if strings.TrimSpace(t.Script) == "" {
			return nil, fmt.Errorf("orchestrator: task %q missing script", t.ID)
		}
		if err := ValidateWorkingDir(t.ID, t.WorkingDir); err != nil {
			return nil, err
		}
		if err := validateTaskEnv(t.ID, t.Env); err != nil {
			return nil, err
		}
		t.Env = normalizeTaskEnv(t.Env)
		if t.Timeout != nil && *t.Timeout <= 0 {
			return nil, fmt.Errorf("orchestrator: task %q has invalid timeout %s", t.ID, t.Timeout.String())
		}
		if err := validateRetryPolicy(t.ID, t.Retry); err != nil {
			return nil, err
		}
		if _, dup := dag.Nodes[t.ID]; dup {
			return nil, fmt.Errorf("orchestrator: duplicate task id %q", t.ID)
		}
		dag.Nodes[t.ID] = &DAGNode{Task: t}
	}

	// Second pass: connect dependency edges and compute indegrees.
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

	// Validate acyclicity with Kahn's algorithm.
	if err := dag.detectCycle(); err != nil {
		return nil, err
	}

	return dag, nil
}

// ValidateWorkingDir keeps workflow validation aligned with the MySQL
// VARCHAR(4096) definition before a backend is selected or data is persisted.
func ValidateWorkingDir(taskID, workingDir string) error {
	if !utf8.ValidString(workingDir) {
		return fmt.Errorf("orchestrator: task %q working_dir is not valid UTF-8", taskID)
	}
	if strings.ContainsRune(workingDir, '\x00') {
		return fmt.Errorf("orchestrator: task %q working_dir contains NUL", taskID)
	}
	if utf8.RuneCountInString(workingDir) > maxWorkingDirCharacters {
		return fmt.Errorf("orchestrator: task %q working_dir exceeds %d characters", taskID, maxWorkingDirCharacters)
	}
	return nil
}

func validateTaskEnv(taskID string, env map[string]string) error {
	for key, value := range env {
		if key == "" || strings.ContainsAny(key, "=\x00") {
			return fmt.Errorf("orchestrator: task %q env key %q is invalid", taskID, key)
		}
		if strings.ContainsRune(value, '\x00') {
			return fmt.Errorf("orchestrator: task %q env %q contains NUL", taskID, key)
		}
		if _, reserved := reservedExecutionEnv[key]; reserved {
			return fmt.Errorf("orchestrator: task %q env %q is reserved for execution identity", taskID, key)
		}
	}
	return nil
}

func normalizeTaskEnv(env map[string]string) map[string]string {
	if len(env) == 0 {
		return nil
	}
	normalized := make(map[string]string, len(env))
	for key, value := range env {
		normalized[key] = value
	}
	return normalized
}

const (
	maxRetryAttempts = 100
	maxRetryBackoff  = 24 * time.Hour
	maxRetryFactor   = 10
)

// validateRetryPolicy accepts only explicitly configured failure categories
// whose execution outcome is safe enough to retry automatically.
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
		types.TaskFailureAbandoned:   true,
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

// Ready returns task IDs whose upstream dependencies are all complete.
func (d *DAG) Ready() []string {
	var ready []string
	for id, node := range d.Nodes {
		if node.InDegree == 0 {
			ready = append(ready, id)
		}
	}
	return ready
}

// MarkDone removes one completed task, decrements child indegrees, and returns
// the downstream tasks that became ready.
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

	// Completed nodes are removed from this run's mutable DAG state.
	delete(d.Nodes, taskID)
	return unblocked, nil
}

// Done reports whether every task node has been consumed.
func (d *DAG) Done() bool {
	return len(d.Nodes) == 0
}

// detectCycle verifies acyclicity with Kahn's topological-sort algorithm.
func (d *DAG) detectCycle() error {
	// Work on an indegree copy so validation does not mutate runtime state.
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
