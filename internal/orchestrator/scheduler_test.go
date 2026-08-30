package orchestrator

import (
	"context"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nexus-ops/nexus-ops/pkg/types"
)

func normalizeWorkflowYAML(s string) []byte {
	// YAML indentation must use spaces; these fixtures occasionally include tabs.
	return []byte(strings.ReplaceAll(s, "\t", "  "))
}

// mockExecutor simulates an executor that completes successfully after a short delay.
func mockExecutor(delay time.Duration) ExecutorFunc {
	return func(ctx context.Context, task TaskDef, _ ExecutionContext, events chan<- types.ExecutionEvent) types.TaskResult {
		start := time.Now()

		// Emit a lightweight execution event.
		events <- types.ExecutionEvent{
			TaskID:    task.ID,
			Kind:      "start",
			Content:   "processing " + task.ID,
			Timestamp: time.Now(),
		}

		select {
		case <-time.After(delay):
			return types.TaskResult{
				ExecutorID: task.ID,
				TaskID:     task.ID,
				Success:    true,
				Output:     "done: " + task.ID,
				Duration:   time.Since(start),
			}
		case <-ctx.Done():
			return types.TaskResult{
				ExecutorID: task.ID,
				TaskID:     task.ID,
				Success:    false,
				Error:      ctx.Err().Error(),
				Duration:   time.Since(start),
			}
		}
	}
}

func TestScheduler_LinearWorkflow(t *testing.T) {
	yaml := `
name: linear
tasks:
  - id: step1
    script: "uptime"
  - id: step2
		script: "uptime"
    depends_on: [step1]
  - id: step3
		script: "uptime"
    depends_on: [step2]
`
	dag, err := ParseWorkflow(normalizeWorkflowYAML(yaml))
	if err != nil {
		t.Fatalf("ParseWorkflow() error: %v", err)
	}

	logger := slog.Default()
	events := make(chan types.ExecutionEvent, 100)
	s := NewScheduler(5, 10*time.Second, 10*time.Second, mockExecutor(10*time.Millisecond), logger)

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
		script: "uptime"
  - id: b
		script: "uptime"
  - id: c
		script: "uptime"
`
	dag, err := ParseWorkflow(normalizeWorkflowYAML(yaml))
	if err != nil {
		t.Fatalf("ParseWorkflow() error: %v", err)
	}

	var maxConcurrent int64
	var current int64

	// Track peak concurrency.
	trackingTask := func(ctx context.Context, task TaskDef, _ ExecutionContext, events chan<- types.ExecutionEvent) types.TaskResult {
		c := atomic.AddInt64(&current, 1)
		for {
			old := atomic.LoadInt64(&maxConcurrent)
			if c <= old || atomic.CompareAndSwapInt64(&maxConcurrent, old, c) {
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
		atomic.AddInt64(&current, -1)
		return types.TaskResult{TaskID: task.ID, ExecutorID: task.ID, Success: true}
	}

	logger := slog.Default()
	events := make(chan types.ExecutionEvent, 100)
	s := NewScheduler(10, 10*time.Second, 10*time.Second, trackingTask, logger)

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
		script: "uptime"
  - id: t2
		script: "uptime"
  - id: t3
		script: "uptime"
  - id: t4
		script: "uptime"
  - id: t5
		script: "uptime"
`
	dag, err := ParseWorkflow(normalizeWorkflowYAML(yaml))
	if err != nil {
		t.Fatalf("ParseWorkflow() error: %v", err)
	}

	var maxConcurrent int64
	var current int64

	trackingTask := func(ctx context.Context, task TaskDef, _ ExecutionContext, events chan<- types.ExecutionEvent) types.TaskResult {
		c := atomic.AddInt64(&current, 1)
		for {
			old := atomic.LoadInt64(&maxConcurrent)
			if c <= old || atomic.CompareAndSwapInt64(&maxConcurrent, old, c) {
				break
			}
		}
		time.Sleep(30 * time.Millisecond)
		atomic.AddInt64(&current, -1)
		return types.TaskResult{TaskID: task.ID, ExecutorID: task.ID, Success: true}
	}

	logger := slog.Default()
	events := make(chan types.ExecutionEvent, 100)
	s := NewScheduler(2, 10*time.Second, 10*time.Second, trackingTask, logger) // max 2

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
		script: "uptime"
`
	dag, err := ParseWorkflow(normalizeWorkflowYAML(yaml))
	if err != nil {
		t.Fatalf("ParseWorkflow() error: %v", err)
	}

	logger := slog.Default()
	events := make(chan types.ExecutionEvent, 100)
	s := NewScheduler(5, 10*time.Second, 10*time.Second, mockExecutor(10*time.Millisecond), logger)

	var collected []types.ExecutionEvent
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
		t.Fatal("expected at least 1 execution event, got 0")
	}
	if collected[0].TaskID != "task1" {
		t.Errorf("event TaskID = %q, want %q", collected[0].TaskID, "task1")
	}
}

func TestScheduler_TaskTimeoutOverride(t *testing.T) {
	// Node-level timeout should override scheduler default task timeout.
	yaml := `
name: timeout-override
tasks:
  - id: slow
    script: "uptime"
    timeout: "20ms"
`
	dag, err := ParseWorkflow(normalizeWorkflowYAML(yaml))
	if err != nil {
		t.Fatalf("ParseWorkflow() error: %v", err)
	}

	slowExec := func(ctx context.Context, task TaskDef, _ ExecutionContext, events chan<- types.ExecutionEvent) types.TaskResult {
		start := time.Now()
		select {
		case <-time.After(200 * time.Millisecond):
			return types.TaskResult{ExecutorID: task.ID, TaskID: task.ID, Success: true, Duration: time.Since(start)}
		case <-ctx.Done():
			return types.TaskResult{ExecutorID: task.ID, TaskID: task.ID, Success: false, Error: ctx.Err().Error(), Duration: time.Since(start)}
		}
	}

	logger := slog.Default()
	events := make(chan types.ExecutionEvent, 10)
	s := NewScheduler(1, 2*time.Second, 2*time.Second, slowExec, logger)

	_, runErr := s.Run(context.Background(), dag, events)
	if runErr == nil {
		t.Fatal("expected Run() to fail due to task timeout override")
	}
}

func TestParseWorkflowRejectsUnsafeRetryPolicy(t *testing.T) {
	abandoned := []byte(`name: abandoned-retry
tasks:
  - id: task
    script: "false"
    retry:
      max_attempts: 2
      initial_backoff: "1ms"
      max_backoff: "1ms"
      multiplier: 1
      retry_on: [ABANDONED]
`)
	if _, err := ParseWorkflow(abandoned); err != nil {
		t.Fatalf("ParseWorkflow() rejected ABANDONED as an automatic retry failure: %v", err)
	}
	unsafe := []byte(strings.Replace(string(abandoned), "ABANDONED", "LOST", 1))
	if _, err := ParseWorkflow(unsafe); err == nil {
		t.Fatal("ParseWorkflow() accepted LOST as an automatic retry failure")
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
	dag, err := ParseWorkflow(normalizeWorkflowYAML(yaml))
	if err != nil {
		t.Fatalf("ParseWorkflow() error: %v", err)
	}

	// Track execution order to verify dependency sequencing.
	var mu sync.Mutex
	var order []string

	orderTask := func(ctx context.Context, task TaskDef, _ ExecutionContext, events chan<- types.ExecutionEvent) types.TaskResult {
		time.Sleep(10 * time.Millisecond)
		mu.Lock()
		order = append(order, task.ID)
		mu.Unlock()
		return types.TaskResult{TaskID: task.ID, ExecutorID: task.ID, Success: true}
	}

	logger := slog.Default()
	events := make(chan types.ExecutionEvent, 100)
	s := NewScheduler(10, 10*time.Second, 10*time.Second, orderTask, logger)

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
