package orchestrator

import (
	"sort"
	"strings"
	"testing"
)

func TestParseWorkflow_LinearChain(t *testing.T) {
	// A → B → C linear dependency chain.
	yaml := `
name: linear-test
tasks:
  - id: task-a
		script: "uptime"
  - id: task-b
		script: "uptime"
    depends_on: [task-a]
  - id: task-c
		script: "uptime"
    depends_on: [task-b]
`
	dag, err := ParseWorkflow([]byte(strings.ReplaceAll(yaml, "\t", "  ")))
	if err != nil {
		t.Fatalf("ParseWorkflow() error: %v", err)
	}

	// Only task-a should be initially ready.
	ready := dag.Ready()
	if len(ready) != 1 || ready[0] != "task-a" {
		t.Fatalf("Ready() = %v, want [task-a]", ready)
	}

	// Complete task-a → task-b should unblock.
	unblocked, err := dag.MarkDone("task-a")
	if err != nil {
		t.Fatalf("MarkDone(task-a) error: %v", err)
	}
	if len(unblocked) != 1 || unblocked[0] != "task-b" {
		t.Fatalf("MarkDone(task-a) unblocked = %v, want [task-b]", unblocked)
	}

	// Complete task-b → task-c should unblock.
	unblocked, err = dag.MarkDone("task-b")
	if err != nil {
		t.Fatalf("MarkDone(task-b) error: %v", err)
	}
	if len(unblocked) != 1 || unblocked[0] != "task-c" {
		t.Fatalf("MarkDone(task-b) unblocked = %v, want [task-c]", unblocked)
	}

	// Complete task-c → DAG should be done.
	_, err = dag.MarkDone("task-c")
	if err != nil {
		t.Fatalf("MarkDone(task-c) error: %v", err)
	}
	if !dag.Done() {
		t.Fatal("DAG should be done after all tasks completed")
	}
}

func TestParseWorkflow_FanOutFanIn(t *testing.T) {
	//    A
	//   / \
	//  B   C
	//   \ /
	//    D
	yaml := `
name: diamond
tasks:
  - id: a
		script: "uptime"
  - id: b
		script: "uptime"
    depends_on: [a]
  - id: c
		script: "uptime"
    depends_on: [a]
  - id: d
		script: "uptime"
    depends_on: [b, c]
`
	dag, err := ParseWorkflow([]byte(strings.ReplaceAll(yaml, "\t", "  ")))
	if err != nil {
		t.Fatalf("ParseWorkflow() error: %v", err)
	}

	ready := dag.Ready()
	if len(ready) != 1 || ready[0] != "a" {
		t.Fatalf("Ready() = %v, want [a]", ready)
	}

	// Complete a → both b and c should unblock.
	unblocked, _ := dag.MarkDone("a")
	sort.Strings(unblocked)
	if len(unblocked) != 2 || unblocked[0] != "b" || unblocked[1] != "c" {
		t.Fatalf("MarkDone(a) unblocked = %v, want [b, c]", unblocked)
	}

	// Complete b → d still blocked (needs c).
	unblocked, _ = dag.MarkDone("b")
	if len(unblocked) != 0 {
		t.Fatalf("MarkDone(b) unblocked = %v, want []", unblocked)
	}

	// Complete c → d unblocks.
	unblocked, _ = dag.MarkDone("c")
	if len(unblocked) != 1 || unblocked[0] != "d" {
		t.Fatalf("MarkDone(c) unblocked = %v, want [d]", unblocked)
	}
}

func TestParseWorkflow_CycleDetected(t *testing.T) {
	yaml := `
name: cyclic
tasks:
  - id: x
		script: "uptime"
    depends_on: [z]
  - id: y
		script: "uptime"
    depends_on: [x]
  - id: z
		script: "uptime"
    depends_on: [y]
`
	_, err := ParseWorkflow([]byte(strings.ReplaceAll(yaml, "\t", "  ")))
	if err == nil {
		t.Fatal("expected cycle detection error, got nil")
	}
}

func TestParseWorkflow_DuplicateID(t *testing.T) {
	yaml := `
name: dup
tasks:
  - id: a
		script: "uptime"
  - id: a
		script: "uptime"
`
	_, err := ParseWorkflow([]byte(strings.ReplaceAll(yaml, "\t", "  ")))
	if err == nil {
		t.Fatal("expected duplicate ID error, got nil")
	}
}

func TestParseWorkflow_MissingScript(t *testing.T) {
	yaml := `
name: missing-script
tasks:
  - id: a
`
	_, err := ParseWorkflow([]byte(yaml))
	if err == nil {
		t.Fatal("expected missing script error, got nil")
	}
}

func TestParseWorkflow_UnknownDependency(t *testing.T) {
	yaml := `
name: bad-dep
tasks:
  - id: a
		script: "uptime"
    depends_on: [nonexistent]
`
	_, err := ParseWorkflow([]byte(strings.ReplaceAll(yaml, "\t", "  ")))
	if err == nil {
		t.Fatal("expected unknown dependency error, got nil")
	}
}

func TestParseWorkflow_TaskExecutionContext(t *testing.T) {
	dag, err := ParseWorkflow([]byte(`
name: execution-context
tasks:
  - id: task
    working_dir: ./runbook
    env:
      FOO: bar
      EMPTY: ""
    script: ./run.sh
`))
	if err != nil {
		t.Fatalf("ParseWorkflow() error: %v", err)
	}
	task := dag.Nodes["task"].Task
	if task.WorkingDir != "./runbook" || task.Env["FOO"] != "bar" {
		t.Fatalf("execution context = working_dir %q env %#v", task.WorkingDir, task.Env)
	}
	if value, ok := task.Env["EMPTY"]; !ok || value != "" {
		t.Fatalf("empty env value = %q, present=%v", value, ok)
	}
}

func TestParseWorkflow_NormalizesExplicitEmptyTaskEnv(t *testing.T) {
	for _, test := range []struct {
		name string
		env  string
	}{
		{name: "omitted"},
		{name: "explicit empty", env: "    env: {}\n"},
	} {
		t.Run(test.name, func(t *testing.T) {
			dag, err := ParseWorkflow([]byte("name: empty-env\ntasks:\n  - id: task\n" + test.env + "    script: true\n"))
			if err != nil {
				t.Fatalf("ParseWorkflow() error: %v", err)
			}
			if dag.Nodes["task"].Task.Env != nil {
				t.Fatalf("normalized empty env = %#v, want nil", dag.Nodes["task"].Task.Env)
			}
		})
	}
}

func TestParseWorkflow_RejectsReservedExecutionIdentityEnv(t *testing.T) {
	for _, key := range []string{EnvWorkflowID, EnvTaskID, EnvAttemptID} {
		t.Run(key, func(t *testing.T) {
			_, err := ParseWorkflow([]byte("name: reserved\ntasks:\n  - id: task\n    env:\n      " + key + ": user\n    script: true\n"))
			if err == nil || !strings.Contains(err.Error(), "reserved for execution identity") {
				t.Fatalf("ParseWorkflow() error = %v, want reserved identity rejection", err)
			}
		})
	}
}

func TestBuildDAG_ValidatesWorkingDirStorageLimit(t *testing.T) {
	for _, test := range []struct {
		name       string
		workingDir string
		wantError  bool
	}{
		{name: "maximum characters", workingDir: strings.Repeat("界", maxWorkingDirCharacters)},
		{name: "over maximum characters", workingDir: strings.Repeat("界", maxWorkingDirCharacters+1), wantError: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := BuildDAG(WorkflowDef{Tasks: []TaskDef{{ID: "task", WorkingDir: test.workingDir, Script: "true"}}})
			if test.wantError {
				if err == nil || !strings.Contains(err.Error(), "working_dir exceeds 4096 characters") {
					t.Fatalf("BuildDAG() error = %v, want working_dir length rejection", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("BuildDAG() error: %v", err)
			}
		})
	}
}
