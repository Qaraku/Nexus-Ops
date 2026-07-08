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
    script: "uptime"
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
    script: "uptime"
  - id: left
    script: "uptime"
    depends_on: [root]
  - id: right
    script: "uptime"
    depends_on: [root]
  - id: sink
    script: "uptime"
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
    script: "uptime"
  - id: t1
    script: "uptime"
  - id: t2
    script: "uptime"
  - id: t3
    script: "uptime"
  - id: t4
    script: "uptime"
  - id: t5
    script: "uptime"
  - id: t6
    script: "uptime"
  - id: t7
    script: "uptime"
  - id: t8
    script: "uptime"
  - id: t9
    script: "uptime"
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
    script: "uptime"
  - id: b
    script: "uptime"
  - id: c
    script: "uptime"
  - id: d
    script: "uptime"
    depends_on: [a, b]
  - id: e
    script: "uptime"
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
