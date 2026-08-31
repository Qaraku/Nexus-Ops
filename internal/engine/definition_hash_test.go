package engine

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/nexus-ops/nexus-ops/internal/orchestrator"
	"github.com/nexus-ops/nexus-ops/internal/repository"
	"github.com/nexus-ops/nexus-ops/internal/repository/inmemory"
	"github.com/nexus-ops/nexus-ops/pkg/types"
)

func TestCanonicalDefinitionHashV1MatchesPreviousRelease(t *testing.T) {
	timeout := 5 * time.Second
	got := canonicalDefinitionHashV1([]byte("name: old\n"), []repository.WorkflowTaskDefinition{{
		WorkflowID: "wf-old",
		TaskID:     "task",
		Script:     "echo old",
		Timeout:    &timeout,
		DependsOn:  []string{"a"},
		Executor:   types.TaskExecutorDocker,
		Image:      "bash:5.2",
	}})
	const want = "28783f74534155a7b53d1ed9767f2084c47eb20d020c568959330f7286835ad9"
	if got != want {
		t.Fatalf("canonicalDefinitionHashV1() = %s, want previous-release fixture %s", got, want)
	}
}

func TestCanonicalDefinitionHashNormalizesEmptyEnv(t *testing.T) {
	nilEnv := normalizedDefinitionForHashTest(t, "wf-empty-env-nil", workflowWithScript("true"))
	emptyEnv := normalizedDefinitionForHashTest(t, "wf-empty-env-map", workflowWithScript("true"))
	// Keep the workflow identity equal so this compares only execution fields.
	emptyEnv.WorkflowID = nilEnv.WorkflowID
	emptyEnv.Tasks[0].WorkflowID = nilEnv.Tasks[0].WorkflowID
	emptyEnv.Tasks[0].Env = map[string]string{}
	if got, want := canonicalDefinitionHash(nilEnv.SourceYAML, nilEnv.Tasks), canonicalDefinitionHash(emptyEnv.SourceYAML, emptyEnv.Tasks); got != want {
		t.Fatalf("canonical hash for empty env = %s, nil env = %s", want, got)
	}
}

func TestCanonicalDefinitionHashIncludesNonEmptyEnv(t *testing.T) {
	first := normalizedDefinitionForHashTest(t, "wf-env-integrity", workflowWithScript("true"))
	first.Tasks[0].Env = map[string]string{"MODE": "success"}
	second := first
	second.Tasks = append([]repository.WorkflowTaskDefinition(nil), first.Tasks...)
	second.Tasks[0].Env = map[string]string{"MODE": "failure"}
	if canonicalDefinitionHash(first.SourceYAML, first.Tasks) == canonicalDefinitionHash(second.SourceYAML, second.Tasks) {
		t.Fatal("canonical hash did not change with non-empty env content")
	}
}

func TestEngine_RecoveryAcceptsExplicitEmptyTaskEnv(t *testing.T) {
	store := inmemory.New()
	workflowID := "wf-explicit-empty-env"
	source := []byte(`name: explicit-empty-env
tasks:
  - id: task
    env: {}
    script: true
`)
	definition := normalizedDefinitionForHashTest(t, workflowID, source)
	if definition.Tasks[0].Env != nil {
		t.Fatalf("definition env = %#v, want nil after normalization", definition.Tasks[0].Env)
	}
	definition.DefinitionHash = canonicalDefinitionHash(definition.SourceYAML, definition.Tasks)
	persistRecoverableDefinitionForHashTest(t, store, definition)

	eng := NewWithStore(testCfg, discardedLogger(), store)
	defer shutdownEngineForTest(t, eng)
	waitForWorkflowStatus(t, eng, workflowID, types.WorkflowSucceeded)
	recovered, err := store.GetWorkflowDefinition(context.Background(), workflowID)
	if err != nil {
		t.Fatalf("GetWorkflowDefinition() error: %v", err)
	}
	if recovered.Tasks[0].Env != nil {
		t.Fatalf("recovered empty env = %#v, want nil", recovered.Tasks[0].Env)
	}
}

func TestEngine_RecoveryAcceptsPreNormalizationEmptyEnvHash(t *testing.T) {
	store := inmemory.New()
	workflowID := "wf-pre-normalization-empty-env"
	source := []byte(`name: pre-normalization-empty-env
tasks:
  - id: task
    env: {}
    script: true
`)
	definition := normalizedDefinitionForHashTest(t, workflowID, source)
	legacyTasks := append([]repository.WorkflowTaskDefinition(nil), definition.Tasks...)
	legacyTasks[0].Env = map[string]string{}
	definition.DefinitionHash = canonicalDefinitionHashRaw(definition.SourceYAML, legacyTasks)
	if definition.DefinitionHash == canonicalDefinitionHash(definition.SourceYAML, definition.Tasks) {
		t.Fatal("pre-normalization empty env hash unexpectedly equals normalized hash")
	}
	persistRecoverableDefinitionForHashTest(t, store, definition)

	eng := NewWithStore(testCfg, discardedLogger(), store)
	defer shutdownEngineForTest(t, eng)
	waitForWorkflowStatus(t, eng, workflowID, types.WorkflowSucceeded)
}

func TestPreNormalizationEmptyEnvHashCannotIgnoreNonEmptyEnv(t *testing.T) {
	source := []byte(`name: empty-env-integrity
tasks:
  - id: task
    env: {}
    script: true
`)
	definition := normalizedDefinitionForHashTest(t, "wf-empty-env-integrity", source)
	legacyTasks := append([]repository.WorkflowTaskDefinition(nil), definition.Tasks...)
	legacyTasks[0].Env = map[string]string{}
	definition.DefinitionHash = canonicalDefinitionHashRaw(definition.SourceYAML, legacyTasks)
	definition.Tasks[0].Env = map[string]string{"MODE": "tampered"}
	if definitionHashMatches(definition) {
		t.Fatal("pre-normalization empty env hash accepted non-empty env")
	}
}

func TestEngine_RecoveryAcceptsPreviousCanonicalDefinitionHash(t *testing.T) {
	store := inmemory.New()
	marker := t.TempDir() + "/previous-canonical-recovered"
	source := workflowWithScript("printf 'recovered\\n' >> " + shellQuote(marker))
	definition := normalizedDefinitionForHashTest(t, "wf-previous-canonical", source)
	definition.DefinitionHash = canonicalDefinitionHashV1(definition.SourceYAML, definition.Tasks)
	persistRecoverableDefinitionForHashTest(t, store, definition)

	eng := NewWithStore(testCfg, discardedLogger(), store)
	defer shutdownEngineForTest(t, eng)
	waitForWorkflowStatus(t, eng, definition.WorkflowID, types.WorkflowSucceeded)
	if got := countFileLines(t, marker); got != 1 {
		t.Fatalf("previous canonical definition executions = %d, want 1", got)
	}
}

func TestEngine_RecoveryRejectsTamperedCanonicalDefinition(t *testing.T) {
	for _, test := range []struct {
		name string
		hash func(repository.WorkflowDefinition) string
	}{
		{
			name: "current canonical",
			hash: func(definition repository.WorkflowDefinition) string {
				return canonicalDefinitionHash(definition.SourceYAML, definition.Tasks)
			},
		},
		{
			name: "previous canonical",
			hash: func(definition repository.WorkflowDefinition) string {
				return canonicalDefinitionHashV1(definition.SourceYAML, definition.Tasks)
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := inmemory.New()
			marker := t.TempDir() + "/tampered-definition-ran"
			definition := normalizedDefinitionForHashTest(t, "wf-tampered-"+strings.ReplaceAll(test.name, " ", "-"), workflowWithScript("true"))
			definition.DefinitionHash = test.hash(definition)
			definition.Tasks[0].Script = "touch " + shellQuote(marker)
			persistRecoverableDefinitionForHashTest(t, store, definition)

			eng := NewWithStore(testCfg, discardedLogger(), store)
			defer shutdownEngineForTest(t, eng)
			snapshot := waitForWorkflowStatus(t, eng, definition.WorkflowID, types.WorkflowFailed)
			if !strings.Contains(snapshot.Workflow.Error, "definition snapshot hash mismatch") {
				t.Fatalf("recovery error = %q, want definition hash mismatch", snapshot.Workflow.Error)
			}
			assertFileAbsent(t, marker)
		})
	}
}

func TestLegacyDefinitionHashesCannotIgnoreNewExecutionContext(t *testing.T) {
	definition := normalizedDefinitionForHashTest(t, "wf-new-context", workflowWithScript("true"))
	definition.Tasks[0].WorkingDir = "/tmp"
	definition.Tasks[0].Env = map[string]string{"MODE": "failure"}
	for name, hash := range map[string]string{
		"previous canonical": canonicalDefinitionHashV1(definition.SourceYAML, definition.Tasks),
		"source YAML legacy": legacyDefinitionHash(definition.SourceYAML),
	} {
		definition.DefinitionHash = hash
		if definitionHashMatches(definition) {
			t.Fatalf("%s hash accepted non-empty working_dir/env", name)
		}
	}

	definition.DefinitionHash = canonicalDefinitionHash(definition.SourceYAML, definition.Tasks)
	if !definitionHashMatches(definition) {
		t.Fatal("current canonical hash rejected valid working_dir/env")
	}
}

func normalizedDefinitionForHashTest(t *testing.T, workflowID string, source []byte) repository.WorkflowDefinition {
	t.Helper()
	dag, err := orchestrator.ParseWorkflow(source)
	if err != nil {
		t.Fatalf("ParseWorkflow() error: %v", err)
	}
	execution := newTaskExecution(discardedLogger())
	if err := execution.registerBuiltinExecutors(); err != nil {
		t.Fatalf("registerBuiltinExecutors() error: %v", err)
	}
	if err := execution.resolve(dag, ""); err != nil {
		t.Fatalf("execution.resolve() error: %v", err)
	}
	definition, err := workflowDefinitionFromDAG(workflowID, source, dag, time.Now().UTC())
	if err != nil {
		t.Fatalf("workflowDefinitionFromDAG() error: %v", err)
	}
	return definition
}

func persistRecoverableDefinitionForHashTest(t *testing.T, store repository.Store, definition repository.WorkflowDefinition) {
	t.Helper()
	now := definition.CreatedAt
	deadline := now.Add(testCfg.WorkflowTimeout)
	err := store.RunInTx(context.Background(), func(ctx context.Context, tx repository.TxStore) error {
		if err := tx.SaveWorkflow(ctx, repository.Workflow{
			WorkflowID: definition.WorkflowID,
			Status:     types.WorkflowPending, Version: 1, SubmittedAt: now, DeadlineAt: &deadline,
			CreatedAt: now, UpdatedAt: now,
		}); err != nil {
			return err
		}
		if err := tx.SaveWorkflowDefinition(ctx, definition); err != nil {
			return err
		}
		for _, task := range definition.Tasks {
			if err := tx.UpsertTask(ctx, repository.WorkflowTask{
				WorkflowID: definition.WorkflowID, TaskID: task.TaskID,
				Status: types.TaskPending, CurrentStep: "queued", Version: 1,
				CreatedAt: now, UpdatedAt: now,
			}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("persist recoverable definition: %v", err)
	}
}
