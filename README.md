# Nexus-Ops

面向 DevOps/SRE 的确定性工作流与任务执行引擎。

Nexus-Ops 用于执行用户定义的 DAG 工作流。每个任务都有明确类型（例如 `shell`、`log_analyzer`、`metrics`），系统通过并发上限控制与确定性路由完成调度和执行。

系统对外提供：
- gRPC 控制面接口：提交工作流、查询状态、订阅事件
- WebSocket 网关：向前端实时推送执行事件
- 健康检查与 Prometheus 指标端点
- 可选 Webhook 接入与可选向量记忆后端

## 解决的问题

很多运维与平台任务仍然依赖零散脚本，常见痛点包括：
- 依赖关系不清晰，执行顺序不稳定
- 状态模型不统一，排障成本高
- 缺少实时执行事件，观测链路断裂
- 缺乏限流与熔断保护，故障容易扩散

Nexus-Ops 通过“可声明、可调度、可观测、可治理”的工作流执行模型来解决这些问题。

## 核心能力

- 基于 DAG 的工作流执行与依赖校验
- 有界并发调度（`orchestrator.max_concurrent_tasks`）
- 确定性任务执行（`TaskDef.type` -> 具体工具）
- 实时事件流（gRPC 服务端流 + WebSocket）
- 工作流级与任务级超时传播（`context.Context`）
- 可插拔工具注册表（`shell`、`log_analyzer`、`metrics`）
- 执行链路熔断与入口限流
- 可选记忆存储（Qdrant 向量检索）

## 架构说明

完整架构图见 [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)。

```text
客户端（gRPC/WS） -> 传输层 -> 引擎 -> 编排器/调度器 -> 执行器 -> 工具
                                                                                                                                                                                    <-> 可选记忆存储
```

## 本地运行（服务端 + CLI）

### 1）编译二进制

```bash
make build
```

### 2）启动服务端

```bash
./bin/nexus-server -config configs/config.yaml
```

说明：
- 若未设置 `NEXUSOPS_MYSQL_DSN`，服务会回退到内存状态存储（开发模式）。
- 默认端口可在 `configs/config.yaml` 中配置。

### 3）提交示例工作流

创建 `tmp/demo.yaml`：

```yaml
name: demo-dag
tasks:
      - id: step-up
            type: shell
            payload:
                  command: "uptime"
      - id: step-df
            type: shell
            payload:
                  command: "df -h"
            depends_on: [step-up]
      - id: step-ps
            type: shell
            payload:
                  command: "ps"
            depends_on: [step-df]
```

提交与查询：

```bash
./bin/nexus-cli --no-color --server localhost:50051 workflow submit tmp/demo.yaml
./bin/nexus-cli --no-color --server localhost:50051 workflow status <workflow-id>
./bin/nexus-cli --no-color --server localhost:50051 workflow stream <workflow-id>
```

健康检查与指标：

```bash
curl -sS http://localhost:8086/healthz
curl -sS http://localhost:8086/readyz
curl -sS http://localhost:8086/metrics | head
```

## 集成测试证据

执行命令：

```bash
go test -v ./test/integration
```

关键端到端验证：
- `TestIntegration_WorkflowLifecycle`：提交 -> 轮询 -> 完成
- `TestIntegration_StreamEvents`：gRPC 事件流推送
- `TestIntegration_ParallelDAG`：并行扇出执行
- `TestIntegration_DiamondDAG`：菱形依赖正确收敛
- `TestIntegration_ErrorHandling`：错误语义（`InvalidArgument`、`NotFound`）
- `TestIntegration_ConcurrentWorkflows`：多工作流并发
- `TestIntegration_HealthzEndpoint`、`TestIntegration_ReadyzEndpoint`、`TestIntegration_MetricsEndpoint`

## 技术栈

| 组件 | 技术 |
|------|------|
| 语言 | Go 1.22+ |
| RPC | gRPC + Protocol Buffers 3 |
| 实时通道 | gorilla/websocket |
| 配置 | YAML（`gopkg.in/yaml.v3`） |
| 日志 | `slog`（标准库） |
| 可选向量后端 | Qdrant |
| 部署 | Docker + Docker Compose |

## 项目结构

```text
nexus-ops/
├── cmd/
│   ├── server/          # 服务端入口
│   └── cli/             # CLI 客户端
├── internal/
│   ├── engine/          # 工作流生命周期与事件扇出
│   ├── orchestrator/    # DAG 与调度器
│   ├── executor/        # 确定性任务执行器
│   ├── transport/       # gRPC、WebSocket、Webhook 接入
│   ├── tools/           # 工具接口与实现
│   ├── memory/          # 可选向量记忆模块
│   └── config/          # 配置加载与校验
├── api/proto/           # Protobuf 服务定义
├── test/integration/    # 端到端集成测试
└── docs/                # 架构与生产文档
```

## 许可证

MIT
