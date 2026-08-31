package mysql

import (
	"strings"
	"testing"
)

func TestSplitMigrationStatements(t *testing.T) {
	statements := splitMigrationStatements(migration0002)
	if len(statements) < 7 {
		t.Fatalf("0002 statements = %d, want definition, attempt and log migration statements", len(statements))
	}
	foundAttempts := false
	foundLogAssociation := false
	for _, statement := range statements {
		if strings.Contains(statement, "workflow_task_attempts") {
			foundAttempts = true
		}
		if strings.Contains(statement, "attempt_id") && strings.Contains(statement, "workflow_task_logs") {
			foundLogAssociation = true
		}
	}
	if !foundAttempts || !foundLogAssociation {
		t.Fatalf("0002 migration is missing attempt tables or log association")
	}
}

func TestRetryMigrationContainsDurableRetryPlan(t *testing.T) {
	statements := splitMigrationStatements(migration0003)
	joined := strings.Join(statements, "\n")
	for _, required := range []string{"deadline_at", "next_run_at", "next_attempt_number", "retry_failure_kind", "retry_max_attempts"} {
		if !strings.Contains(joined, required) {
			t.Fatalf("0003 migration does not persist %q", required)
		}
	}
}

func TestTaskExecutorMigrationFreezesBackendAndImage(t *testing.T) {
	joined := strings.Join(splitMigrationStatements(migration0004), "\n")
	for _, required := range []string{"executor", "image", "workflow_task_definitions"} {
		if !strings.Contains(joined, required) {
			t.Fatalf("0004 migration does not persist %q", required)
		}
	}
}

func TestTaskExecutionContextMigrationPersistsWorkingDirAndEnv(t *testing.T) {
	joined := strings.Join(splitMigrationStatements(migration0005), "\n")
	for _, required := range []string{"working_dir", "env_json", "workflow_task_definitions"} {
		if !strings.Contains(joined, required) {
			t.Fatalf("0005 migration does not persist %q", required)
		}
	}
}
