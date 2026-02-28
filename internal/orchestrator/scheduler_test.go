package orchestrator

import (
	"context"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nexus-ops/nexus-ops/pkg/types"
)

// mockAgent simulates an agent that completes successfully after a short delay.
func mockAgent(delay time.Duration) AgentFunc {
	return func(ctx context.Context, task TaskDef, events chan<- types.ReasoningEvent) types.TaskResult {
		start := time.Now()

		// Emit a reasoning event.
		events <- types.ReasoningEvent{
			AgentID:   task.ID,
			Step:      "think",
			Content:   "processing " + task.ID,
			Timestamp: time.Now(),
		}

		select {
		case <-time.After(delay):
			return types.TaskResult{
				AgentID:  task.ID,
				TaskID:   task.ID,
				Success:  true,
				Output:   "done: " + task.ID,
				Duration: time.Since(start),
			}
		case <-ctx.Done():
			return types.TaskResult{
				AgentID:  task.ID,
				TaskID:   task.ID,
				Success:  false,
				Error:    ctx.Err().Error(),
				Duration: time.Since(start),
			}
		}
	}
}

func TestScheduler_LinearWorkflow(t *testing.T) {
	yaml := `
name: linear
tasks:
  - id: step1
    agent: sre
    prompt: "first"
  - id: step2
    agent: sre
    prompt: "second"
    depends_on: [step1]
  - id: step3
    agent: sre
    prompt: "third"
    depends_on: [step2]
`
	dag, err := ParseWorkflow([]byte(yaml))
	if err != nil {
		t.Fatalf("ParseWorkflow() error: %v", err)
	}

	logger := slog.Default()
	events := make(chan types.ReasoningEvent, 100)
	s := NewScheduler(5, 10*time.Second, mockAgent(10*time.Millisecond), logger)

	results, err := s.Run(context.Background(), dag, events)
	if err != nil {
		t.Fatalf("Run() error: %v", err)
	}
	if len(results) != 3 {
		t.Fatalf("got %d results, want 3", len(results))
	}

	// All should succeed.
	for _, r := range results {
		if !r.Success {
			t.Errorf("task %q failed: %s", r.TaskID, r.Error)
		}
	}
}

func TestScheduler_ParallelFanOut(t *testing.T) {
	// Three independent tasks — all should run concurrently.
	yaml := `
name: parallel
tasks:
  - id: a
    agent: sre
    prompt: "a"
  - id: b
    agent: sre
    prompt: "b"
  - id: c
    agent: sre
    prompt: "c"
`
	dag, err := ParseWorkflow([]byte(yaml))
	if err != nil {
		t.Fatalf("ParseWorkflow() error: %v", err)
	}

	var maxConcurrent int64
	var current int64

	// Track peak concurrency.
	trackingAgent := func(ctx context.Context, task TaskDef, events chan<- types.ReasoningEvent) types.TaskResult {
		c := atomic.AddInt64(&current, 1)
		for {
			old := atomic.LoadInt64(&maxConcurrent)
			if c <= old || atomic.CompareAndSwapInt64(&maxConcurrent, old, c) {
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
		atomic.AddInt64(&current, -1)
		return types.TaskResult{TaskID: task.ID, AgentID: task.ID, Success: true}
	}

	logger := slog.Default()
	events := make(chan types.ReasoningEvent, 100)
	s := NewScheduler(10, 10*time.Second, trackingAgent, logger)

	results, err := s.Run(context.Background(), dag, events)
	if err != nil {
		t.Fatalf("Run() error: %v", err)
	}
	if len(results) != 3 {
		t.Fatalf("got %d results, want 3", len(results))
	}

	peak := atomic.LoadInt64(&maxConcurrent)
	if peak < 3 {
		t.Errorf("peak concurrency = %d, expected 3 (all tasks parallel)", peak)
	}
}

func TestScheduler_Backpressure(t *testing.T) {
	// 5 independent tasks but max concurrency = 2.
	yaml := `
name: backpressure
tasks:
  - id: t1
    agent: sre
    prompt: "1"
  - id: t2
    agent: sre
    prompt: "2"
  - id: t3
    agent: sre
    prompt: "3"
  - id: t4
    agent: sre
    prompt: "4"
  - id: t5
    agent: sre
    prompt: "5"
`
	dag, err := ParseWorkflow([]byte(yaml))
	if err != nil {
		t.Fatalf("ParseWorkflow() error: %v", err)
	}

	var maxConcurrent int64
	var current int64

	trackingAgent := func(ctx context.Context, task TaskDef, events chan<- types.ReasoningEvent) types.TaskResult {
		c := atomic.AddInt64(&current, 1)
		for {
			old := atomic.LoadInt64(&maxConcurrent)
			if c <= old || atomic.CompareAndSwapInt64(&maxConcurrent, old, c) {
				break
			}
		}
		time.Sleep(30 * time.Millisecond)
		atomic.AddInt64(&current, -1)
		return types.TaskResult{TaskID: task.ID, AgentID: task.ID, Success: true}
	}

	logger := slog.Default()
	events := make(chan types.ReasoningEvent, 100)
	s := NewScheduler(2, 10*time.Second, trackingAgent, logger) // max 2

	results, err := s.Run(context.Background(), dag, events)
	if err != nil {
		t.Fatalf("Run() error: %v", err)
	}
	if len(results) != 5 {
		t.Fatalf("got %d results, want 5", len(results))
	}

	peak := atomic.LoadInt64(&maxConcurrent)
	if peak > 2 {
		t.Errorf("peak concurrency = %d, exceeded semaphore limit of 2", peak)
	}
}

func TestScheduler_EventStreaming(t *testing.T) {
	yaml := `
name: events-test
tasks:
  - id: task1
    agent: sre
    prompt: "check"
`
	dag, err := ParseWorkflow([]byte(yaml))
	if err != nil {
		t.Fatalf("ParseWorkflow() error: %v", err)
	}

	logger := slog.Default()
	events := make(chan types.ReasoningEvent, 100)
	s := NewScheduler(5, 10*time.Second, mockAgent(10*time.Millisecond), logger)

	var collected []types.ReasoningEvent
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for e := range events {
			collected = append(collected, e)
		}
	}()

	_, err = s.Run(context.Background(), dag, events)
	close(events)
	wg.Wait()

	if err != nil {
		t.Fatalf("Run() error: %v", err)
	}
	if len(collected) == 0 {
		t.Fatal("expected at least 1 reasoning event, got 0")
	}
	if collected[0].AgentID != "task1" {
		t.Errorf("event AgentID = %q, want %q", collected[0].AgentID, "task1")
	}
}

func TestScheduler_DiamondDependency(t *testing.T) {
	//    A
	//   / \
	//  B   C
	//   \ /
	//    D
	yaml := `
name: diamond
tasks:
  - id: a
    agent: sre
    prompt: "root"
  - id: b
    agent: sre
    prompt: "left"
    depends_on: [a]
  - id: c
    agent: sre
    prompt: "right"
    depends_on: [a]
  - id: d
    agent: sre
    prompt: "join"
    depends_on: [b, c]
`
	dag, err := ParseWorkflow([]byte(yaml))
	if err != nil {
		t.Fatalf("ParseWorkflow() error: %v", err)
	}

	// Track execution order to verify dependency sequencing.
	var mu sync.Mutex
	var order []string

	orderAgent := func(ctx context.Context, task TaskDef, events chan<- types.ReasoningEvent) types.TaskResult {
		time.Sleep(10 * time.Millisecond)
		mu.Lock()
		order = append(order, task.ID)
		mu.Unlock()
		return types.TaskResult{TaskID: task.ID, AgentID: task.ID, Success: true}
	}

	logger := slog.Default()
	events := make(chan types.ReasoningEvent, 100)
	s := NewScheduler(10, 10*time.Second, orderAgent, logger)

	results, err := s.Run(context.Background(), dag, events)
	if err != nil {
		t.Fatalf("Run() error: %v", err)
	}
	if len(results) != 4 {
		t.Fatalf("got %d results, want 4", len(results))
	}

	// "a" must come before "b" and "c"; "d" must come last.
	mu.Lock()
	defer mu.Unlock()

	indexOf := func(id string) int {
		for i, v := range order {
			if v == id {
				return i
			}
		}
		return -1
	}

	if indexOf("a") > indexOf("b") || indexOf("a") > indexOf("c") {
		t.Errorf("task 'a' should execute before 'b' and 'c'; order = %v", order)
	}
	if indexOf("d") < indexOf("b") || indexOf("d") < indexOf("c") {
		t.Errorf("task 'd' should execute after 'b' and 'c'; order = %v", order)
	}

	// Results should be all success.
	sort.Slice(results, func(i, j int) bool { return results[i].TaskID < results[j].TaskID })
	for _, r := range results {
		if !r.Success {
			t.Errorf("task %q failed", r.TaskID)
		}
	}
}
