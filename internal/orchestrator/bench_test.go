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
    agent: sre
    prompt: "benchmark"
    tools: []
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
    agent: sre
    prompt: "root"
    tools: []
  - id: left
    agent: sre
    prompt: "left"
    tools: []
    depends_on: [root]
  - id: right
    agent: sre
    prompt: "right"
    tools: []
    depends_on: [root]
  - id: sink
    agent: sre
    prompt: "sink"
    tools: []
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
    agent: sre
    prompt: "t0"
    tools: []
  - id: t1
    agent: sre
    prompt: "t1"
    tools: []
  - id: t2
    agent: sre
    prompt: "t2"
    tools: []
  - id: t3
    agent: sre
    prompt: "t3"
    tools: []
  - id: t4
    agent: sre
    prompt: "t4"
    tools: []
  - id: t5
    agent: sre
    prompt: "t5"
    tools: []
  - id: t6
    agent: sre
    prompt: "t6"
    tools: []
  - id: t7
    agent: sre
    prompt: "t7"
    tools: []
  - id: t8
    agent: sre
    prompt: "t8"
    tools: []
  - id: t9
    agent: sre
    prompt: "t9"
    tools: []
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
    agent: sre
    prompt: "a"
    tools: []
  - id: b
    agent: sre
    prompt: "b"
    tools: []
  - id: c
    agent: sre
    prompt: "c"
    tools: []
  - id: d
    agent: sre
    prompt: "d"
    tools: []
    depends_on: [a, b]
  - id: e
    agent: sre
    prompt: "e"
    tools: []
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
