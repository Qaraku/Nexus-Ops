# Nexus-Ops

> Deterministic workflow & task execution engine for DevOps/SRE

Nexus-Ops is a concurrent workflow engine written in Go. It executes user-defined DAG workflows made of typed tasks (for example: `shell`, `log_analyzer`, `metrics`) using a bounded scheduler and a deterministic task executor.

It exposes a gRPC control plane to submit workflows, query status, and stream execution events, plus a WebSocket gateway for real-time event streaming to browser clients.

## Architecture

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the full system blueprint.

```
Client (gRPC/WS) → Transport → Engine → Orchestrator/Scheduler → Executor → Tools
                                                                                                                                                                                     ↕
                                                                                                                                                             (optional) Memory Store
```

## Workflow definition

Workflows are submitted as YAML:

```yaml
name: example
tasks:
      - id: disk
            type: shell
            payload:
                  command: "df -h"
            timeout: "10s"
      - id: scan-logs
            type: log_analyzer
            payload:
                  file: "syslog"
                  pattern: "(?i)error"
                  lines: 50
            depends_on: [disk]
```

## Key Features

- **DAG-based workflow engine** — Dependency resolution and deterministic execution order
- **Bounded concurrency** — Configurable scheduler limit (`orchestrator.max_concurrent_tasks`)
- **Deterministic task execution** — Strongly typed `TaskDef` with explicit `type` + structured `payload`
- **Event streaming** — Real-time `ExecutionEvent` stream over gRPC and WebSocket
- **Timeout coverage** — Per-workflow timeout + per-task override with `context.Context` cancellation
- **Pluggable tool registry** — Log analysis, host metrics, sandboxed shell execution
- **Optional memory store** — Vector-backed record persistence/search (Qdrant)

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
│   ├── engine/          # Workflow lifecycle + event fan-out
│   ├── orchestrator/    # Workflow DAG + bounded scheduler
│   ├── executor/        # Deterministic task executor
│   ├── transport/
│   │   ├── grpc/        # gRPC server, handlers, interceptors
│   │   └── ws/          # WebSocket gateway
│   ├── memory/          # Optional vector-backed record store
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
