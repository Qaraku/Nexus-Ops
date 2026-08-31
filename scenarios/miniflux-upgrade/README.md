# Miniflux 2.2.13 → 2.2.14 migration workload

这是一个只依赖 Docker Compose 的 Miniflux migration workload。它提供两个独立的 PostgreSQL 环境：一个证明正常升级路径，一个保持真实的 `hstore` ownership 条件以复现 2.2.14 migration incident。

## 为什么选这两个版本

fixture 使用真实 release image/tag：

```text
ghcr.io/miniflux/miniflux:2.2.13
ghcr.io/miniflux/miniflux:2.2.14
```

Miniflux 官方 Docker 文档支持 pinned version、`DATABASE_URL`、`RUN_MIGRATIONS`、`CREATE_ADMIN`，并给出 `/usr/bin/miniflux -healthcheck auto` 的 healthcheck 形式。本 scenario 使用这些真实 image/runtime 行为，不修改 Miniflux binary 或 source。

Miniflux 2.2.14 的 release note 移除了数据库层对 `hstore` 的依赖；同期真实 issue 记录了从 2.2.13 升级时的日志：`current_version=117 latest_version=120`，在 `[Migration v119]` 报 `pq: must be owner of extension hstore`，随后服务退出。这个 workload 直接构造该数据库 ownership 条件，让真实 Miniflux 2.2.14 migration 产生失败。

## 两个环境

Compose project 名称是 `nextops-miniflux-upgrade`，network 是同名的独立 network；数据库分别使用 named volumes：

```text
control-db  + control
failure-db  + failure
```

### Control environment

- PostgreSQL 16，数据库和 runtime role 都是 `miniflux`。
- Miniflux 2.2.13 首次启动执行真实 migrations，并创建 `fixture-admin`。
- 按 flush sessions、停止服务、`pg_dump`、restore 验证、准备 2.2.14 image、2.2.14 `-migrate`、启动、healthcheck 的顺序升级。
- 成功条件：2.2.14 container healthy，running image tag 是 `2.2.14`。

### Failure environment

数据库初始化脚本以 PostgreSQL superuser 执行：

```sql
CREATE ROLE miniflux LOGIN PASSWORD 'miniflux';
CREATE DATABASE miniflux OWNER miniflux;
\connect miniflux
CREATE EXTENSION hstore;
```

因此验证条件是：

```text
current database: miniflux
runtime database user: miniflux
hstore extension owner: postgres
```

2.2.13 先在该数据库上正常启动；切换到 2.2.14 后，脚本执行真实 `miniflux -migrate`，要求非零退出并匹配 `[Migration v119]` 与 `must be owner of extension hstore`。随后还机械断言 2.2.14 container 的 Docker health status 为 `unhealthy`、进程以 exit code 1 退出，并且数据库 `schema_version == 118`。没有 `exit 1` 注入，也没有修改 Miniflux 源码。

## 运行

从 repository root 执行：

```bash
./scenarios/miniflux-upgrade/run.sh reset
./scenarios/miniflux-upgrade/run.sh control
./scenarios/miniflux-upgrade/run.sh reset
./scenarios/miniflux-upgrade/run.sh failure
```

一次执行两个独立环境：

```bash
./scenarios/miniflux-upgrade/run.sh all
```

其他命令：

```bash
./scenarios/miniflux-upgrade/run.sh status
./scenarios/miniflux-upgrade/run.sh stop
```

`MINIFLUX_CONTROL_PORT`、`MINIFLUX_FAILURE_PORT` 可改宿主机端口，`MINIFLUX_ARTIFACT_DIR` 可改输出目录。`reset` 删除本 Compose project 的容器、两个 named volumes 和 scenario 生成的 artifacts，下一次运行会重新初始化数据库。

## Backup 与检查

control 和 failure 都先 flush sessions、停止对应 Miniflux，再生成：

```text
artifacts/<environment>/database.dump
artifacts/<environment>/manifest
artifacts/<environment>/backup.verified
```

`database.dump` 使用 PostgreSQL native custom-format `pg_dump`。验证会把 dump restore 到 disposable `postgres:16` database，并查询 `users` 与 `schema_version`。failure 环境还会在升级前查询 `pg_extension`，将 `hstore` owner 写入 manifest。

failure 的 migration log 和随后尝试启动服务的 log 分别保存为：

```text
artifacts/failure/migration.log
artifacts/failure/service.log
```

## Operation matrix

| Step | Required input | Operation | External side effect | Output | File/artifact | Safe to rerun automatically? | Failure state | Operator next action |
|---|---|---|---|---|---|---|---|---|
| Start control 2.2.13 | Empty control volume, Compose file | Start DB and Miniflux with `RUN_MIGRATIONS=1`, `CREATE_ADMIN=1` | DB schema migrations and admin row; service starts | Healthy control service | Compose logs | Only on an empty or known-existing DB; do not assume create-admin is harmless | DB may be partially migrated or service unhealthy | Inspect logs; reset or continue from observed schema |
| Start failure 2.2.13 | Empty failure volume, init SQL | Create runtime role/database, superuser-owned hstore; start real 2.2.13 | DB role/database/extension and Miniflux schema are created | Healthy old service plus ownership evidence | `failure/manifest` | Only on a known fixture state; init SQL is not rerunnable against an existing cluster | Extension may exist with wrong owner, service may be unhealthy | Query `pg_extension`; reset if fixture shape is wrong |
| Flush sessions | Running old Miniflux and DB | Run real `miniflux -flush-sessions` | Session rows are deleted/changed | Flush command result | Compose output | Yes before stop; it is a database mutation but intended to be repeatable | DB remains reachable but sessions may already be gone | Record command result and continue if DB is consistent |
| Stop service | Running old service | Stop only Miniflux; keep DB running | HTTP service unavailable; DB remains unchanged by stop | Quiescent app state | Compose state | Yes | Service is stopped | Keep stopped during dump |
| Dump database | Stopped service, healthy DB | Native `pg_dump -Fc` | Reads DB, writes dump | Restorable dump | `database.dump` | Yes while service is stopped; overwrite only same snapshot | Dump can be partial/corrupt | Do not migrate; recreate and verify backup |
| Verify backup | Dump, disposable PostgreSQL image | Restore and query admin/schema version | Disposable DB only | Proven usable backup | `backup.verified` | Yes | Migration is not allowed to proceed without it | Fix backup and rerun verification |
| Run control migration | Verified control backup, 2.2.14 image | Run real `miniflux -migrate` | DB schema moves from old version toward latest | Zero exit and migration logs | Compose output | Only after backup; migration changes persistent schema | DB may be partially migrated; old binary is not assumed safe | Preserve dump/logs; inspect migration state |
| Start control new version | Migrated control DB | Start 2.2.14 and wait for health | HTTP service starts | Healthy new service | Compose state | Usually safe after successful migration; verify image and DB first | Service can be unhealthy despite successful command | Inspect logs and healthcheck |
| Run failure migration | Verified failure backup, hstore owner != miniflux, 2.2.14 image | Run real `miniflux -migrate` | Migration attempts DB changes then fails at v119 | Nonzero exit with actual ownership error | `migration.log` | No blind retry: partial migration state must be inspected | DB may be partially migrated; old 2.2.13 is not automatically safe to start | Preserve dump; inspect schema/version and choose manual restore or ownership repair |
| Start failure new version | Failed 2.2.14 migration | Attempt normal 2.2.14 start | Container exits/unhealthy; no healthy app endpoint | Failure logs | `service.log` | No; retry only after operator resolves DB ownership/migration state | Service is not healthy and DB has migration failure evidence | Use pre-upgrade dump or documented manual DB fix; no automatic recovery here |

## Failure 后的现实状态

脚本在 migration 失败后不会假设数据库回滚到了 2.2.13，也不会把 failure 改写成“服务仍可用”。它保留：

- 2.2.14 migration 的原始日志；
- failure database named volume；
- pre-upgrade `database.dump` 和 `backup.verified`；
- 2.2.14 service 的 Docker health status 为 `unhealthy`，container 以 exit code 1 退出；
- migration 失败后实际的 `schema_version == 118`（不是假设自动回滚）；
- 可再次查询的 `hstore` owner。

本轮不实现自动 rollback、manual retry、reconciliation 或 recovery state。真实 operator 的下一步需要根据数据库版本和备份决定是修复 extension ownership，还是恢复一致性备份后再启动旧/新版本。

文档明确保留质疑机制：若真实 image 不可拉取、release 行为与 issue 不符、ownership 条件不成立或 failure 不能由真实 migration 产生，Codex 应记录事实、假设、已尝试验证和建议，而不是伪造 `exit 1` 的成功结果。

## Official references

- Miniflux Docker installation: https://miniflux.app/docs/docker.html
- Miniflux configuration parameters: https://miniflux.app/docs/configuration.html
- Miniflux 2.2.14 release: https://github.com/miniflux/v2/releases/tag/2.2.14
- Real hstore ownership incident: https://github.com/miniflux/v2/issues/3854

## 通过 Nexus-Ops 执行现有 Runbook

使用 host-local Nexus-Ops profile，并确保 server 可访问 Docker daemon。下面的相对命令从 repository root 发出仅为方便；nexus-server 进程可以从任意目录启动：

```bash
./bin/nexus-server -config scenarios/nexus-ops-config.yaml
```

Control path 直接调用现有 `reset` 和 `control` command：

```bash
./bin/nexus-cli --no-color --server localhost:15151 \
  workflow submit scenarios/miniflux-upgrade/workflow-control.yaml
```

Failure path 仍调用现有 `failure` command。Workflow 通过普通、持久化的 Task `env` 声明 `MINIFLUX_PROPAGATE_MIGRATION_FAILURE=1`；它不是 Secret 机制。脚本完成真实 migration failure、owner/schema/log 断言后，将捕获到的真实 migration exit code 返回给 Nexus-Ops，因此 Workflow/Attempt 为 `FAILED`，而不是用假的 `exit 1` 注入失败。

```bash
./bin/nexus-cli --no-color --server localhost:15151 \
  workflow submit scenarios/miniflux-upgrade/workflow-failure.yaml

./bin/nexus-cli --no-color --server localhost:15151 workflow status <workflow-id> --raw
./bin/nexus-cli --no-color --server localhost:15151 \
  workflow attempts <workflow-id> miniflux-upgrade-failure --raw
./bin/nexus-cli --no-color --server localhost:15151 \
  workflow logs <attempt-id> --limit 100 --forward
```

与 Gitea 相同，Workflow 不理解 Miniflux version、hstore ownership 或 recovery；这些事实继续由 `run.sh` 和真实 PostgreSQL/Miniflux 进程产生。
