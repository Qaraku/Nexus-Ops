package orchestrator

import (
	"testing"
)

// BenchmarkParseWorkflow measures the cost of parsing and validating
// a workflow YAML definition into a DAG.
func BenchmarkParseWorkflow_SingleTask(b *testing.B) {
	yaml := []byte(`
name: bench
tasks:
  - id: task1
    type: shell
    payload:
      command: "uptime"
`)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := ParseWorkflow(yaml)
		if err != nil {
			b.Fatalf("parse: %v", err)
		}
	}
}

// BenchmarkParseWorkflow_DiamondDAG benchmarks parsing a 4-node diamond DAG.
func BenchmarkParseWorkflow_DiamondDAG(b *testing.B) {
	yaml := []byte(`
name: diamond
tasks:
  - id: root
    type: shell
    payload:
      command: "uptime"
  - id: left
    type: shell
    payload:
      command: "uptime"
    depends_on: [root]
  - id: right
    type: shell
    payload:
      command: "uptime"
    depends_on: [root]
  - id: sink
    type: shell
    payload:
      command: "uptime"
    depends_on: [left, right]
`)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := ParseWorkflow(yaml)
		if err != nil {
			b.Fatalf("parse: %v", err)
		}
	}
}

// BenchmarkParseWorkflow_WideDAG benchmarks parsing a 10-task fan-out workflow.
func BenchmarkParseWorkflow_WideDAG(b *testing.B) {
	yaml := []byte(`
name: wide
tasks:
  - id: t0
    type: shell
    payload:
      command: "uptime"
  - id: t1
    type: shell
    payload:
      command: "uptime"
  - id: t2
    type: shell
    payload:
      command: "uptime"
  - id: t3
    type: shell
    payload:
      command: "uptime"
  - id: t4
    type: shell
    payload:
      command: "uptime"
  - id: t5
    type: shell
    payload:
      command: "uptime"
  - id: t6
    type: shell
    payload:
      command: "uptime"
  - id: t7
    type: shell
    payload:
      command: "uptime"
  - id: t8
    type: shell
    payload:
      command: "uptime"
  - id: t9
    type: shell
    payload:
      command: "uptime"
`)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := ParseWorkflow(yaml)
		if err != nil {
			b.Fatalf("parse: %v", err)
		}
	}
}

// BenchmarkDAG_Ready benchmarks finding ready tasks in a large DAG.
func BenchmarkDAG_Ready(b *testing.B) {
	yaml := []byte(`
name: ready-bench
tasks:
  - id: a
    type: shell
    payload:
      command: "uptime"
  - id: b
    type: shell
    payload:
      command: "uptime"
  - id: c
    type: shell
    payload:
      command: "uptime"
  - id: d
    type: shell
    payload:
      command: "uptime"
    depends_on: [a, b]
  - id: e
    type: shell
    payload:
      command: "uptime"
    depends_on: [c]
`)
	dag, err := ParseWorkflow(yaml)
	if err != nil {
		b.Fatalf("parse: %v", err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = dag.Ready()
	}
}
