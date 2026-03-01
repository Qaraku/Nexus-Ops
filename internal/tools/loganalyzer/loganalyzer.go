// Package loganalyzer implements the LogAnalyzer tool, which reads
// and searches structured log files on the host filesystem.
package loganalyzer

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

// Input is the JSON schema the agent sends to the LogAnalyzer.
type Input struct {
	File    string `json:"file"`              // Relative path under basePath (e.g. "syslog").
	Pattern string `json:"pattern,omitempty"` // Regex pattern to match. Empty = return all.
	Lines   int    `json:"lines,omitempty"`   // Max lines to return (tail). 0 = default.
}

// Output is the JSON result returned to the agent.
type Output struct {
	File      string   `json:"file"`
	Pattern   string   `json:"pattern,omitempty"`
	Matches   []string `json:"matches"`
	LineCount int      `json:"line_count"`
	Truncated bool     `json:"truncated"`
}

// Analyzer searches log files for regex patterns within a sandboxed
// base directory. File paths are resolved relative to basePath to
// prevent directory traversal.
type Analyzer struct {
	basePath string // Root directory for allowed log files.
	maxLines int    // Upper bound on returned lines.
}

// New creates a LogAnalyzer. basePath is the root directory that
// log files are resolved relative to. maxLines caps the output.
func New(basePath string, maxLines int) *Analyzer {
	if maxLines <= 0 {
		maxLines = 1000
	}
	return &Analyzer{basePath: basePath, maxLines: maxLines}
}

// Name implements tools.Tool.
func (a *Analyzer) Name() string { return "log_analyzer" }

// Description implements tools.Tool.
func (a *Analyzer) Description() string {
	return "Searches log files for regex patterns within a sandboxed directory"
}

// Execute implements tools.Tool. It validates the file path, compiles the
// regex pattern, and returns matching lines from the tail of the file.
func (a *Analyzer) Execute(ctx context.Context, input json.RawMessage) (json.RawMessage, error) {
	var in Input
	if err := json.Unmarshal(input, &in); err != nil {
		return nil, fmt.Errorf("log_analyzer: invalid input: %w", err)
	}

	if strings.TrimSpace(in.File) == "" {
		return nil, fmt.Errorf("log_analyzer: file path is required")
	}

	// Resolve and validate the file path to prevent directory traversal.
	absPath, err := a.safePath(in.File)
	if err != nil {
		return nil, fmt.Errorf("log_analyzer: %w", err)
	}

	maxLines := in.Lines
	if maxLines <= 0 || maxLines > a.maxLines {
		maxLines = a.maxLines
	}

	// Compile the regex pattern if provided.
	var re *regexp.Regexp
	if in.Pattern != "" {
		re, err = regexp.Compile(in.Pattern)
		if err != nil {
			return nil, fmt.Errorf("log_analyzer: invalid pattern: %w", err)
		}
	}

	// Read and filter the file.
	matches, truncated, err := a.readAndFilter(ctx, absPath, re, maxLines)
	if err != nil {
		return nil, fmt.Errorf("log_analyzer: %w", err)
	}

	out := Output{
		File:      in.File,
		Pattern:   in.Pattern,
		Matches:   matches,
		LineCount: len(matches),
		Truncated: truncated,
	}

	result, _ := json.Marshal(out)
	return result, nil
}

// safePath resolves the file path relative to basePath and ensures it
// does not escape via directory traversal ("..").
func (a *Analyzer) safePath(file string) (string, error) {
	// Clean and join with base path.
	cleaned := filepath.Clean(file)
	if filepath.IsAbs(cleaned) {
		return "", fmt.Errorf("absolute paths are not allowed: %s", file)
	}

	absPath := filepath.Join(a.basePath, cleaned)

	// Ensure the resolved path is still under basePath.
	absBase, _ := filepath.Abs(a.basePath)
	absResolved, _ := filepath.Abs(absPath)
	if !strings.HasPrefix(absResolved, absBase) {
		return "", fmt.Errorf("path escapes base directory: %s", file)
	}

	return absPath, nil
}

// readAndFilter reads the file line by line, applies the regex filter,
// and returns the last maxLines matching lines.
func (a *Analyzer) readAndFilter(ctx context.Context, path string, re *regexp.Regexp, maxLines int) ([]string, bool, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, false, fmt.Errorf("cannot open file: %w", err)
	}
	defer f.Close()

	var all []string
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		// Respect context cancellation for large files.
		if ctx.Err() != nil {
			return nil, false, ctx.Err()
		}

		line := scanner.Text()
		if re == nil || re.MatchString(line) {
			all = append(all, line)
		}
	}

	if err := scanner.Err(); err != nil {
		return nil, false, fmt.Errorf("error reading file: %w", err)
	}

	// Return the tail (last maxLines).
	truncated := len(all) > maxLines
	if truncated {
		all = all[len(all)-maxLines:]
	}

	return all, truncated, nil
}
