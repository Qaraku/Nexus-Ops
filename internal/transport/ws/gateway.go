// Package ws implements the WebSocket gateway that streams agent
// reasoning events (chain-of-thought) to connected frontend clients
// in real-time. It reads from the orchestrator's event channel and
// broadcasts JSON-encoded events to all active WebSocket connections.
package ws
