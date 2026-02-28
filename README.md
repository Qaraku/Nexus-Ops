# Nexus-Ops

> Multi-Agent Workflow Engine for Automated DevOps/SRE

Nexus-Ops is a concurrent, multi-agent orchestration engine written in Go. It schedules autonomous AI agents that collaborate to diagnose and remediate infrastructure issues — reading logs, analyzing Prometheus metrics, executing safe shell commands — all coordinated through a DAG-based workflow engine with real-time observability via WebSocket streaming.

## Architecture

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the full system blueprint.

```
Client (gRPC/WS) → Transport → Orchestrator → Agent Runtime → Tools
                                                     ↕
                                               Memory / RAG (Qdrant)
```

## Key Features

- **DAG-based Workflow Engine** — Define multi-step agent workflows with dependency resolution
- **Concurrent Agent Runtime** — Each agent runs as an isolated goroutine with context-based lifecycle
- **Channel-driven Communication** — Fan-out/fan-in patterns, backpressure, zero shared mutable state
- **gRPC Control Plane** — Typed RPCs for workflow submission and agent management
- **WebSocket Streaming** — Real-time chain-of-thought reasoning streamed to frontend clients
- **RAG Memory** — Vector DB-backed retrieval for incident context and runbook knowledge
- **DevOps Tool Suite** — Log analysis, Prometheus metrics queries, sandboxed shell execution

## Tech Stack

| Component | Technology |
|-----------|------------|
| Language | Go 1.22+ |
| RPC | gRPC + Protobuf 3 |
| Real-time | gorilla/websocket |
| Vector DB | Qdrant |
| Config | YAML (`gopkg.in/yaml.v3`) |
| Logging | `slog` (stdlib) |
| Deploy | Docker + Docker Compose |

## Project Structure

```
nexus-ops/
├── cmd/
│   ├── server/          # Engine server entry point
│   └── cli/             # CLI client
├── internal/
│   ├── orchestrator/    # Workflow DAG engine + scheduler
│   ├── agent/           # Agent runtime + reasoning loop
│   ├── transport/
│   │   ├── grpc/        # gRPC server, handlers, interceptors
│   │   └── ws/          # WebSocket gateway
│   ├── memory/          # Vector DB / RAG integration
│   ├── tools/           # DevOps tool registry + implementations
│   └── config/          # Configuration loading
├── api/proto/           # Protobuf service definitions
├── pkg/types/           # Shared public types
├── configs/             # Runtime config files
├── deployments/         # Docker, Compose, K8s manifests
├── scripts/             # Build & deploy helper scripts
└── docs/                # Architecture documentation
```

## Quick Start

```bash
# Build
make build

# Run the server
make run

# Run tests
make test
```

## License

MIT
