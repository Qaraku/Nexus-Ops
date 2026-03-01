package loganalyzer

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// helper creates a temp dir with a log file and returns (basePath, cleanup).
func setupTestLog(t *testing.T, filename, content string) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, filename), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestName(t *testing.T) {
	a := New("/tmp", 100)
	if a.Name() != "log_analyzer" {
		t.Fatalf("expected name 'log_analyzer', got %q", a.Name())
	}
}

func TestReadAllLines(t *testing.T) {
	content := "line1\nline2\nline3\n"
	dir := setupTestLog(t, "test.log", content)
	a := New(dir, 100)

	input, _ := json.Marshal(Input{File: "test.log"})
	raw, err := a.Execute(context.Background(), input)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var out Output
	json.Unmarshal(raw, &out)

	if out.LineCount != 3 {
		t.Fatalf("expected 3 lines, got %d", out.LineCount)
	}
	if out.Truncated {
		t.Fatal("expected not truncated")
	}
}

func TestRegexFilter(t *testing.T) {
	content := "INFO starting server\nERROR connection refused\nINFO request ok\nERROR timeout\n"
	dir := setupTestLog(t, "app.log", content)
	a := New(dir, 100)

	input, _ := json.Marshal(Input{File: "app.log", Pattern: "^ERROR"})
	raw, err := a.Execute(context.Background(), input)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var out Output
	json.Unmarshal(raw, &out)

	if out.LineCount != 2 {
		t.Fatalf("expected 2 error lines, got %d", out.LineCount)
	}
	for _, m := range out.Matches {
		if !strings.HasPrefix(m, "ERROR") {
			t.Fatalf("expected ERROR prefix, got %q", m)
		}
	}
}

func TestTruncation(t *testing.T) {
	// Create a file with 50 lines, limit to 10.
	var lines []string
	for i := 0; i < 50; i++ {
		lines = append(lines, "log line")
	}
	dir := setupTestLog(t, "big.log", strings.Join(lines, "\n")+"\n")
	a := New(dir, 10)

	input, _ := json.Marshal(Input{File: "big.log"})
	raw, err := a.Execute(context.Background(), input)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var out Output
	json.Unmarshal(raw, &out)

	if out.LineCount != 10 {
		t.Fatalf("expected 10 lines, got %d", out.LineCount)
	}
	if !out.Truncated {
		t.Fatal("expected truncated=true")
	}
}

func TestDirectoryTraversal(t *testing.T) {
	a := New("/tmp/logs", 100)

	tests := []string{
		"../../etc/passwd",
		"/etc/passwd",
	}
	for _, file := range tests {
		input, _ := json.Marshal(Input{File: file})
		_, err := a.Execute(context.Background(), input)
		if err == nil {
			t.Fatalf("expected error for traversal path %q", file)
		}
	}
}

func TestInvalidPattern(t *testing.T) {
	dir := setupTestLog(t, "test.log", "data\n")
	a := New(dir, 100)

	input, _ := json.Marshal(Input{File: "test.log", Pattern: "[invalid"})
	_, err := a.Execute(context.Background(), input)
	if err == nil {
		t.Fatal("expected error for invalid regex")
	}
}

func TestFileNotFound(t *testing.T) {
	a := New(t.TempDir(), 100)

	input, _ := json.Marshal(Input{File: "nonexistent.log"})
	_, err := a.Execute(context.Background(), input)
	if err == nil {
		t.Fatal("expected error for nonexistent file")
	}
}

func TestEmptyFilePath(t *testing.T) {
	a := New("/tmp", 100)

	input, _ := json.Marshal(Input{File: ""})
	_, err := a.Execute(context.Background(), input)
	if err == nil {
		t.Fatal("expected error for empty file path")
	}
}

func TestInvalidJSON(t *testing.T) {
	a := New("/tmp", 100)

	_, err := a.Execute(context.Background(), []byte("{bad"))
	if err == nil {
		t.Fatal("expected error for invalid JSON")
	}
}

func TestLinesOverride(t *testing.T) {
	// 20 lines, ask for 5 via input.
	var lines []string
	for i := 0; i < 20; i++ {
		lines = append(lines, "line")
	}
	dir := setupTestLog(t, "test.log", strings.Join(lines, "\n")+"\n")
	a := New(dir, 1000)

	input, _ := json.Marshal(Input{File: "test.log", Lines: 5})
	raw, err := a.Execute(context.Background(), input)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var out Output
	json.Unmarshal(raw, &out)

	if out.LineCount != 5 {
		t.Fatalf("expected 5 lines, got %d", out.LineCount)
	}
}
