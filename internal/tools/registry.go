// Package tools 定义 Tool 接口以及可插拔的工具注册表。
// 所有 DevOps 工具（日志分析、指标查询、Shell 执行等）都实现该接口，
// 并在此注册以供任务执行阶段按名称调用。
package tools

import (
	"context"
	"encoding/json"
)

// Tool 是所有可被任务调用工具必须实现的接口。
// 每个工具都是可独立调用的能力单元。
type Tool interface {
	// Name 返回工具唯一标识。
	Name() string

	// Description 返回工具的人类可读说明，
	// 用于诊断信息、日志与 CLI 帮助展示。
	Description() string

	// Execute 使用给定 JSON 输入执行工具并返回 JSON 结果。
	// context 承载来自编排层的超时与取消信号。
	Execute(ctx context.Context, input json.RawMessage) (json.RawMessage, error)
}

// Registry 保存按名称索引的工具集合。
// 当前实现不加锁，约定在启动阶段完成 Register，运行期只读 Get/List。
type Registry struct {
	tools map[string]Tool
}

// NewRegistry 创建空的工具注册表。
func NewRegistry() *Registry {
	return &Registry{tools: make(map[string]Tool)}
}

// Register 向注册表添加工具。
// 若同名工具已存在则 panic，以快速暴露启动配置错误。
func (r *Registry) Register(t Tool) {
	if _, exists := r.tools[t.Name()]; exists {
		panic("tools: duplicate registration for " + t.Name())
	}
	r.tools[t.Name()] = t
}

// Get 按名称获取工具；未找到时返回 nil。
func (r *Registry) Get(name string) Tool {
	return r.tools[name]
}

// List 返回当前已注册的工具名称集合。
// 由于 map 遍历特性，返回顺序不保证稳定。
func (r *Registry) List() []string {
	names := make([]string, 0, len(r.tools))
	for n := range r.tools {
		names = append(names, n)
	}
	return names
}
