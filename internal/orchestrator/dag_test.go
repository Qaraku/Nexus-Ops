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
		type: shell
		payload:
			command: "uptime"
  - id: task-b
		type: shell
		payload:
			command: "uptime"
    depends_on: [task-a]
  - id: task-c
		type: shell
		payload:
			command: "uptime"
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
		type: shell
		payload:
			command: "uptime"
  - id: b
		type: shell
		payload:
			command: "uptime"
    depends_on: [a]
  - id: c
		type: shell
		payload:
			command: "uptime"
    depends_on: [a]
  - id: d
		type: shell
		payload:
			command: "uptime"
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
		type: shell
		payload:
			command: "uptime"
    depends_on: [z]
  - id: y
		type: shell
		payload:
			command: "uptime"
    depends_on: [x]
  - id: z
		type: shell
		payload:
			command: "uptime"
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
		type: shell
		payload:
			command: "uptime"
  - id: a
		type: shell
		payload:
			command: "uptime"
`
	_, err := ParseWorkflow([]byte(strings.ReplaceAll(yaml, "\t", "  ")))
	if err == nil {
		t.Fatal("expected duplicate ID error, got nil")
	}
}

func TestParseWorkflow_UnknownDependency(t *testing.T) {
	yaml := `
name: bad-dep
tasks:
  - id: a
		type: shell
		payload:
			command: "uptime"
    depends_on: [nonexistent]
`
	_, err := ParseWorkflow([]byte(strings.ReplaceAll(yaml, "\t", "  ")))
	if err == nil {
		t.Fatal("expected unknown dependency error, got nil")
	}
}
