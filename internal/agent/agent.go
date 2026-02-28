// Package agent defines the agent runtime. Each agent is a self-contained
// reasoning loop (observe → think → act → reflect) that runs as an
// independent goroutine. Agents communicate with the orchestrator via
// channels and access DevOps tools through the tool registry.
package agent
