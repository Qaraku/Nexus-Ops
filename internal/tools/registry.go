// Package tools defines the Tool interface and the pluggable tool registry.
// All DevOps tools (log analyzer, metrics reader, shell executor) implement
// the Tool interface and are registered here for agent access.
package tools

import (
	"context"
	"encoding/json"
)

// Tool is the interface that all agent-callable tools must implement.
// Each tool is a self-contained capability that an agent can invoke
// during its reasoning loop.
type Tool interface {
	// Name returns the unique identifier for this tool.
	Name() string

	// Description returns a human-readable summary of what this tool does.
	// This is provided to the agent's LLM for tool-selection reasoning.
	Description() string

	// Execute runs the tool with the given JSON input and returns
	// a JSON result. The context carries deadlines and cancellation
	// signals from the orchestrator.
	Execute(ctx context.Context, input json.RawMessage) (json.RawMessage, error)
}

// Registry is a thread-safe collection of registered tools.
// Agents look up tools by name at runtime.
type Registry struct {
	tools map[string]Tool
}

// NewRegistry creates an empty tool registry.
func NewRegistry() *Registry {
	return &Registry{tools: make(map[string]Tool)}
}

// Register adds a tool to the registry. Panics if a tool with the
// same name is already registered (fail-fast on misconfiguration).
func (r *Registry) Register(t Tool) {
	if _, exists := r.tools[t.Name()]; exists {
		panic("tools: duplicate registration for " + t.Name())
	}
	r.tools[t.Name()] = t
}

// Get retrieves a tool by name. Returns nil if not found.
func (r *Registry) Get(name string) Tool {
	return r.tools[name]
}

// List returns the names of all registered tools.
func (r *Registry) List() []string {
	names := make([]string, 0, len(r.tools))
	for n := range r.tools {
		names = append(names, n)
	}
	return names
}
