# Nexus-Ops

单机持久化 DAG 工作流运行时，面向可信的本地运维与开发任务。

Nexus-Ops 用于执行用户定义的 DAG 工作流。默认任务通过本地 `bash -c` 执行；启用 Docker Executor 后，每个 task attempt 在独立容器中运行。系统通过并发上限控制与拓扑排序完成调度。

系统对外提供：
- gRPC 控制面接口：提交、列表、状态、attempt/日志查询、事件订阅与取消
- WebSocket 网关：向前端实时推送执行事件
- 健康检查与 Prometheus 指标端点
- 可选 Webhook 接入

## 解决的问题

很多运维与平台任务仍然依赖零散脚本，常见问题包括：
- 依赖关系不清晰，执行顺序不稳定
- 状态模型不统一，排障成本高
- 缺少实时执行事件，观测链路断裂
- 缺少统一的并发与资源边界，容易互相挤占执行容量

Nexus-Ops 提供提交时定义快照、持久化状态、DAG 调度与 attempt 级执行事实；它不是多租户隔离平台，也不是分布式 CI/CD 系统。

## 核心能力

- 基于 DAG 的工作流执行与依赖校验
- 单 Engine 全局 task 槽位 + 每工作流上限；等待任务按工作流轮转，避免宽 DAG 独占执行容量
- 默认本地 Bash 执行（`TaskDef.script`，通过 `bash -c` 运行）
- 可配置 Docker Executor：容器生命周期、退出码、日志、超时与取消仍归属同一 task attempt
- 实时事件流（gRPC 服务端流 + WebSocket）
- 工作流级与任务级超时传播（`context.Context`）
- Executor 为嵌入方提供 Hook 扩展点；默认服务未启用命令白名单或 Shell 内容安全策略
- gRPC/Webhook 入口限流

## 架构说明

```text
客户端（gRPC/WS） -> 传输层 -> Engine 全局公平 task slots -> DAG 调度器 -> 执行器（local bash | docker）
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
    script: "uptime"
  - id: step-df
    script: "df -h"
    depends_on: [step-up]
  - id: step-ps
    script: "ps"
    depends_on: [step-df]
```

CLI 操作路径：

```bash
./bin/nexus-cli --no-color --server localhost:50051 workflow submit tmp/demo.yaml
./bin/nexus-cli --no-color --server localhost:50051 workflow list
./bin/nexus-cli --no-color --server localhost:50051 workflow status <workflow-id>
./bin/nexus-cli --no-color --server localhost:50051 workflow attempts <workflow-id> <task-id>
./bin/nexus-cli --no-color --server localhost:50051 workflow logs <attempt-id>
./bin/nexus-cli --no-color --server localhost:50051 workflow stream <workflow-id>
./bin/nexus-cli --no-color --server localhost:50051 workflow cancel <workflow-id>
```

`workflow cancel` 对运行中 Workflow 传播取消，并清除其等待中的 retry 计划；成功输出 Workflow ID 与操作完成后的真实状态。非终态 Workflow 收敛为 `CANCELLED`；已经 `SUCCEEDED`、`FAILED` 或 `CANCELLED` 的 Workflow 保持原终态并按实际状态返回。

健康检查与指标：

```bash
curl -sS http://localhost:8086/healthz
curl -sS http://localhost:8086/readyz
curl -sS http://localhost:8086/metrics | head
```

## Task 局部执行上下文

Task 可显式声明工作目录和仅属于该次子进程的环境变量：

```yaml
tasks:
  - id: runbook
    executor: local
    working_dir: ./runbooks/example
    env:
      MODE: failure
      FOO: bar
    script: ./run.sh
```

- Local 绝对 `working_dir` 是宿主机绝对路径；相对路径由 CLI 按 workflow 文件所在目录解析为绝对路径后冻结，server 启动目录不参与解析。直接调用 gRPC 时，若 Local Task 使用相对路径，请同时提供绝对且 server 可见的 `workflow_base_dir`。
- Docker 绝对 `working_dir` 是容器内绝对路径，并覆盖 workspace 的默认 `--workdir`；相对路径按已配置的 `workspace_mount_path` 解析，没有 workspace mount 时拒绝提交。workspace mount 本身仍会保留。
- 子进程继承执行器基础环境，Task `env` 覆盖普通变量；`NEXUSOPS_WORKFLOW_ID`、`NEXUSOPS_TASK_ID`、`NEXUSOPS_ATTEMPT_ID` 是保留身份变量，用户不能覆盖。
- 未声明 `env` 与显式 `env: {}` 都表示“没有 Task 覆盖变量”，提交时统一规范化为空定义；非空 `env` 仍完整进入 definition hash 和持久化快照。
- `working_dir` 和 `env` 都进入不可变 workflow definition；重试和 Engine 重启恢复继续使用提交时冻结的值。未声明这两个字段的旧 Workflow 保持原行为。

## Docker Executor（可选）

当前默认仍是 `local`，以保持既有可信本机部署兼容。要以容器作为默认后端，请使用 `deployments/docker-config.yaml`，或在运行配置中设置：

```yaml
execution:
  default_executor: docker
  docker:
    default_image: "bash:5.2" # 镜像必须提供 bash
    network: "none"
    memory_limit: "512m"
    cpu_limit: 1
    pids_limit: 128
    read_only_rootfs: true
```

也可以只为单个任务选择容器和镜像；提交时解析后的 `executor` 与 `image` 会冻结到工作流定义快照，重试和重启恢复不会改用新的默认镜像。

```yaml
tasks:
  - id: lint
    executor: docker
    image: "bash:5.2"
    script: "printf 'lint in container\\n'"
```

容器执行默认使用 `--network none`、`--cap-drop ALL`、`no-new-privileges`、只读根文件系统、受限 tmpfs，以及可选 CPU、内存和 PID 限制。取消或 Engine shutdown 时，会先按唯一容器名执行 `docker kill`、`docker rm -f`，再等待 Docker CLI 退出。

Docker daemon/socket 仍是高权限宿主机能力；不得把它暴露给不可信用户或任务。`workspace_host_path` 仅支持服务端配置的一个绝对目录，默认不挂载；若启用挂载，优先保持 `workspace_read_only: true`。需要写入产物的隔离卷与产物管理不在当前版本范围内。

如果 Nexus-Ops 自身运行在容器中，Docker Executor 还需要显式向该服务容器授权 daemon 访问，例如受控环境中的 `/var/run/docker.sock` 挂载；这会显著扩大该服务容器的宿主机权限，不能作为多租户隔离方案。

## 全局资源控制

`orchestrator.max_concurrent_tasks` 是**单个 Engine 的全局 task 进程槽位**，所有工作流共同使用；`max_concurrent_tasks_per_workflow` 限制一条工作流同时占用的槽位，设为 `0` 时继承全局值。多个工作流同时排队时，槽位按工作流轮转分配，避免一个包含大量并行节点的 DAG 长期占满容量。

```yaml
orchestrator:
  max_concurrent_tasks: 8
  max_concurrent_tasks_per_workflow: 3
```

`/metrics` 可查询 `nexus_global_task_slots_capacity`、`nexus_global_task_slots_in_use` 和 `nexus_global_task_slots_waiting`。这控制的是 Engine 内的并发进程数；Docker 的 CPU、内存、PID 限制仍是每个容器的限制，不等于主机级配额或多实例调度。

## 输出与日志边界

每个 attempt 的 stdout 结果和持久化事件日志分别受服务端配置限制，默认分别为 1 MiB 与 4 MiB：

```yaml
execution:
  max_captured_output_bytes: 1048576 # TaskResult 中 stdout 的内存上限
  max_log_bytes_per_attempt: 4194304 # stdout/stderr/执行事件的持久化总上限
```

超过 stdout 上限时，TaskResult 保留已捕获前缀并追加截断标记；超过日志上限时，系统只追加一条 `log_truncated` 事件，不再继续写入该 attempt 的日志。实时事件和历史日志均携带 `attempt_id`，因此重试产生的多次执行不会混为同一条任务日志。该限制防止高输出命令耗尽 Engine 内存或日志存储，不能替代外部日志归档。

## 任务级保守重试

默认不会重试。只有任务显式声明 `retry`，且失败类别与退出码都在允许列表中，才会创建新的执行 attempt；`max_attempts` 包含首次执行。

```yaml
tasks:
  - id: fetch
    script: "./fetch.sh"
    retry:
      max_attempts: 3
      initial_backoff: "1s"
      max_backoff: "10s"
      multiplier: 2
      jitter: 0.2
      retry_on: [EXIT_NON_ZERO, TIMEOUT]
      retry_exit_codes: [7, 28]
```

- 每次重试都会产生独立的 attempt、日志和 attempt 编号；旧 attempt 不会被复用。
- `WAITING_RETRY` 与绝对 `next_run_at` 会持久化。正常服务关闭保留等待计划，重启后按原时间继续；用户取消会使其失效。
- `CANCELLED`、`LOST`、`ABANDONED`、状态持久化失败及未知结果永远不会自动重试。
- 重试不等于业务幂等。任务作者必须保证对外部系统的副作用可安全重复；脚本可使用 `NEXUSOPS_WORKFLOW_ID`、`NEXUSOPS_TASK_ID`、`NEXUSOPS_ATTEMPT_ID` 实现业务去重。

## 集成测试证据

执行命令：

```bash
go test -mod=vendor -v ./test/integration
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
| 语言 | Go 1.25 |
| RPC | gRPC + Protocol Buffers 3 |
| 实时通道 | gorilla/websocket |
| 配置 | YAML（`gopkg.in/yaml.v3`） |
| 日志 | `slog`（标准库） |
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
│   ├── executor/        # Bash 命令沙盒（Hook 链安全拦截）
│   ├── transport/       # gRPC、WebSocket、Webhook 接入
│   ├── repository/      # 状态持久化（MySQL/InMemory，乐观锁）
│   ├── observability/   # 手写 Prometheus 指标
│   ├── config/          # 配置加载与校验
│   └── middleware/      # gRPC 拦截器（限流、request-id）
├── api/proto/           # Protobuf 服务定义
└── test/integration/    # 端到端集成测试
```

## 许可证

MIT
