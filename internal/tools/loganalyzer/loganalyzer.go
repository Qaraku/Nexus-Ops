// Package loganalyzer 实现日志分析工具。
// 该工具在主机文件系统中读取日志，并按规则检索匹配行。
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

	"github.com/nexus-ops/nexus-ops/internal/tools"
)

// Input 是 log_analyzer 工具的 JSON 输入结构。
type Input struct {
	File    string `json:"file"`              // basePath 下的相对路径，例如 "syslog"。
	Pattern string `json:"pattern,omitempty"` // 正则匹配表达式；为空表示不过滤。
	Lines   int    `json:"lines,omitempty"`   // 最多返回行数（取尾部）；0 表示默认值。
}

// Output 是返回给调用方的 JSON 结果结构。
type Output struct {
	File      string   `json:"file"`
	Pattern   string   `json:"pattern,omitempty"`
	Matches   []string `json:"matches"`
	LineCount int      `json:"line_count"`
	Truncated bool     `json:"truncated"`
}

// Analyzer 在受限基目录内按正则检索日志。
// 所有文件路径都相对 basePath 解析，以降低目录穿越风险。
type Analyzer struct {
	basePath string // 允许访问的日志根目录。
	maxLines int    // 返回行数上限。
}

// 编译期接口断言：确保 Analyzer 实现了 tools.Tool。
var _ tools.Tool = (*Analyzer)(nil)

// New 创建 Analyzer。
// basePath 是日志根目录，maxLines 用于限制输出规模。
func New(basePath string, maxLines int) *Analyzer {
	if maxLines <= 0 {
		maxLines = 1000
	}
	return &Analyzer{basePath: basePath, maxLines: maxLines}
}

// Name 返回工具名。
func (a *Analyzer) Name() string { return "log_analyzer" }

// Description 返回工具描述。
func (a *Analyzer) Description() string {
	return "Searches log files for regex patterns within a sandboxed directory"
}

// Execute 执行日志检索。
// 处理流程：解析输入 -> 路径安全校验 -> 编译正则 -> 读取并过滤 -> 返回尾部结果。
func (a *Analyzer) Execute(ctx context.Context, input json.RawMessage) (json.RawMessage, error) {
	var in Input
	if err := json.Unmarshal(input, &in); err != nil {
		return nil, fmt.Errorf("log_analyzer: invalid input: %w", err)
	}

	if strings.TrimSpace(in.File) == "" {
		return nil, fmt.Errorf("log_analyzer: file path is required")
	}

	// 解析并校验路径，阻断目录穿越访问。
	absPath, err := a.safePath(in.File)
	if err != nil {
		return nil, fmt.Errorf("log_analyzer: %w", err)
	}

	maxLines := in.Lines
	if maxLines <= 0 || maxLines > a.maxLines {
		maxLines = a.maxLines
	}

	// 若提供 pattern，则先编译正则。
	var re *regexp.Regexp
	if in.Pattern != "" {
		re, err = regexp.Compile(in.Pattern)
		if err != nil {
			return nil, fmt.Errorf("log_analyzer: invalid pattern: %w", err)
		}
	}

	// 读取文件并应用过滤规则。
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

// safePath 将路径解析到 basePath 下，并检查是否越界。
func (a *Analyzer) safePath(file string) (string, error) {
	// 先清理路径并拼接到基目录。
	cleaned := filepath.Clean(file)
	if filepath.IsAbs(cleaned) {
		return "", fmt.Errorf("absolute paths are not allowed: %s", file)
	}

	absPath := filepath.Join(a.basePath, cleaned)

	// 确认解析后的绝对路径仍处于 basePath 范围内。
	absBase, _ := filepath.Abs(a.basePath)
	absResolved, _ := filepath.Abs(absPath)
	if !strings.HasPrefix(absResolved, absBase) {
		return "", fmt.Errorf("path escapes base directory: %s", file)
	}

	return absPath, nil
}

// readAndFilter 按行读取文件，应用正则过滤，
// 最终返回最近的 maxLines 条匹配行。
func (a *Analyzer) readAndFilter(ctx context.Context, path string, re *regexp.Regexp, maxLines int) ([]string, bool, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, false, fmt.Errorf("cannot open file: %w", err)
	}
	defer f.Close()

	var all []string
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		// 大文件场景下响应取消信号，避免无意义扫描。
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

	// 返回尾部 maxLines 条结果。
	truncated := len(all) > maxLines
	if truncated {
		all = all[len(all)-maxLines:]
	}

	return all, truncated, nil
}
