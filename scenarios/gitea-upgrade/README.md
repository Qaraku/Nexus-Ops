# Gitea 1.26.4 → 1.27.0 upgrade workload

这是一个只依赖 Docker Compose 的、可销毁的 Gitea 有状态升级 fixture。它刻意不调用 Nexus-Ops：目标是先把一个 operator、Shell 或 Codex 在真实服务上需要做的工作跑通。

## 为什么选这两个版本

fixture 使用真实 release image/tag：

```text
docker.gitea.com/gitea:1.26.4
docker.gitea.com/gitea:1.27.0
```

这是跨 minor version 的升级，不是只替换 patch tag。Gitea 官方说明：patch 版本通常共享数据库结构，而跨 minor 版本会升级数据库结构；升级后的数据库不能假设仍可由旧版本使用。因此升级前必须保留可恢复的一致性备份。官方升级顺序包含停止服务、备份数据库、配置和数据文件，再启动新版本，让启动阶段执行必要 migration。

本 fixture 使用 PostgreSQL 16，数据库角色和数据库归 Gitea 使用。Gitea 官方文档也明确建议 PostgreSQL 用户优先使用 `pg_dump` 等 native dump 工具，而不是只依赖 XORM dump。

## Fixture 内容

- `db`：PostgreSQL 16，named volume `gitea_db_data`。
- `gitea`：named volume `gitea_data`，独立 network `nextops-gitea-upgrade`。
- 一个管理员：`fixture-admin`。
- 一个普通用户：`fixture-user`。
- 一个普通用户拥有的公开 repository：`fixture-user/upgrade-fixture`。
- repository 由 Git CLI 创建并 push，包含三次真实 commit；`main` 的最终 HEAD SHA 写入 manifest。
- 一个数据库-backed Issue：`Upgrade fixture issue`。
- 一个 APP_DATA_PATH 下的独立 application-data marker：`/data/gitea/data/fixture/application-data.json`。
- 宿主机只保存本 scenario 生成的临时 checkout 和 backup artifact，不使用宿主机已有 Git 数据。
- 不连接 Nexus-Ops 自己的 MySQL，不使用 Kubernetes、MinIO、Redis、Actions runner 或外部 object storage。

测试密码只用于本地 fixture，不是生产配置。

## 运行

从 repository root 执行：

```bash
./scenarios/gitea-upgrade/run.sh reset
./scenarios/gitea-upgrade/run.sh baseline
```

`baseline` 会按以下顺序执行：

```text
reset
→ start Gitea 1.26.4 + PostgreSQL
→ create users, repository, commits, issue and app-data marker
→ snapshot invariants
→ stop Gitea
→ pg_dump
→ archive data, repositories and configuration
→ disposable PostgreSQL restore + record checks
→ archive unpack + git fsck + HEAD check
→ prepare the exact Gitea 1.27.0 image
→ start Gitea 1.27.0 and let startup migration run
→ readiness/version/invariant checks
```

也可以分步运行：

```bash
./scenarios/gitea-upgrade/run.sh init
./scenarios/gitea-upgrade/run.sh backup
./scenarios/gitea-upgrade/run.sh verify-backup
./scenarios/gitea-upgrade/run.sh prepare
./scenarios/gitea-upgrade/run.sh upgrade
./scenarios/gitea-upgrade/run.sh verify
./scenarios/gitea-upgrade/run.sh status
```

可通过 `GITEA_HTTP_PORT` 改宿主机 HTTP 端口，通过 `GITEA_ARTIFACT_DIR` 改 backup 输出目录。`reset` 会删除本 Compose project 的 named volumes、容器以及 scenario 自己生成的 artifacts；它是下一次完全重建的边界。

## Backup artifact 与验证

`backup` 会生成：

```text
artifacts/backup/
├── database.dump
├── gitea-data.tar.gz
├── repositories.tar.gz
├── configuration/app.ini
└── manifest
```

`database.dump` 是 PostgreSQL native custom-format dump。验证不是检查文件是否存在：

1. 启动一次 disposable `postgres:16` container。
2. 将 `database.dump` restore 到 disposable database。
3. 查询 `fixture-user`、`upgrade-fixture` 和 `Upgrade fixture issue` 的关键记录。
4. 解包 `gitea-data.tar.gz`，确认 APP_DATA_PATH marker 和 `app.ini` 存在。
5. 对独立的 `configuration/app.ini` 与 data archive 中的 `app.ini` 做 SHA-256 比较，并核对 manifest 中记录的 hash。
6. 解包 `repositories.tar.gz`，对 bare repository 执行 `git fsck --full --no-reflogs`。
7. 确认 backup repository 的 `HEAD` 与升级前 manifest 中的 SHA 相同。
8. 只有上述步骤都成功才创建 `backup.verified`，`upgrade` 会拒绝没有它的运行。

因此这里明确区分：

```text
backup created
≠
backup proven usable
```

本 fixture 选择在 Gitea 停止后分别保存数据库、Gitea data、repositories 和 configuration，而不是只复制 PostgreSQL volume。这样能验证真实的多部分状态边界。

## 升级后成功条件

`verify` 必须同时确认：

```text
running version == 1.27.0
fixture-admin exists
fixture-user exists
fixture-user/upgrade-fixture exists
repository main HEAD == pre-upgrade expected SHA
Upgrade fixture issue exists
APP_DATA_PATH marker exists and has the same SHA
```

## Operation matrix

| Step | Required input | Operation | External side effect | Output | File/artifact | Safe to rerun automatically? | Failure state | Operator next action |
|---|---|---|---|---|---|---|---|---|
| Start old fixture | Compose file, named volumes | Start PostgreSQL and Gitea 1.26.4; wait for health/version | Containers start; DB may accept connections | Running 1.26.4 endpoint | Compose logs | Yes while state is known-good | Service may be starting or unhealthy | Inspect logs; do not seed until ready |
| Seed | Healthy 1.26.4 | CLI user creation, API repo/issue creation, Git CLI commits/push, app-data write | DB rows, Git refs/objects, APP_DATA_PATH file are created | Users, repo, 3 commits, issue, marker | Temporary checkout; snapshot inputs | Only before seeding or after verifying idempotent state; blind repeat can add commits/issues | Partial seed may exist | Query API/repo and finish or reset; do not assume empty DB |
| Snapshot | Seeded fixture | Record user/repo/issue, HEAD and file SHAs | Writes no service state | Stable invariants | `backup/manifest` | Yes if values are read from the same running state | Manifest may describe a partial/incorrect fixture | Re-run after restoring a complete seed |
| Stop Gitea | Running 1.26.4 | Stop application before backup | Gitea unavailable; DB remains running | Quiescent application state | Compose state | Yes | Service stays stopped | Keep it stopped while backup runs |
| Database dump | Stopped Gitea, healthy PostgreSQL, manifest | Run native `pg_dump` | Reads DB; produces dump | PostgreSQL custom-format dump | `database.dump` | Yes while Gitea remains stopped; overwrite only same snapshot | Dump may be incomplete/corrupt | Do not upgrade; inspect dump command and DB |
| File backup | Stopped Gitea, mounted volume | Copy `/data`, split data/repositories/configuration archives | Reads named volume | Archives and config copy | `gitea-data.tar.gz`, `repositories.tar.gz`, `configuration/app.ini` | Yes while stopped | Missing or partial archive | Recreate backup from the same quiescent state |
| Verify backup | All backup artifacts, disposable PostgreSQL image | Restore/query dump; unpack; `git fsck`; compare HEAD | Starts/removes disposable verifier only | Proven usable backup marker | `backup.verified` | Yes; no production mutation | Upgrade must not proceed | Repair/recreate backup; keep old Gitea stopped |
| Start new version | `backup.verified`, same DB/data volumes | Start real 1.27.0 image | Gitea startup may migrate DB; DB schema can change | Running 1.27.0 or migration error | New-version logs | Only after a failed pre-start attempt is understood; migration is not assumed idempotent | DB may already be migrated partially or fully; old Gitea may no longer be safe to start | Treat backup as recovery source; inspect logs; no automatic rollback in this scenario |
| Verify upgrade | Healthy 1.27.0, manifest | API, Git remote, file and version checks | Read-only checks | Upgrade evidence | Command output | Yes | Service may be live but data invariant may fail | Stop service, preserve evidence, decide manual restore |

## Failure and recovery boundary

- Backup verification failure **must stop the procedure**; the script refuses to run `upgrade` without `backup.verified`.
- Once 1.27.0 has started database migration, the database is no longer assumed compatible with 1.26.4. Do not blindly restart the old image.
- Recovery capability in this workload comes from the pre-upgrade consistent backup, not from an automatic rollback implemented here.
- This scenario intentionally does not implement rollback, retry policy, reconciliation, or a Nexus-Ops-specific executor.

The runbook is intentionally suitable for an operator, Shell, or Codex. **Shell currently can perform the happy path.** Codex may pause and raise a challenge instead of forcing the run if the release image is unavailable, the upgrade path differs from the documented path, the backup cannot be proven restorable, or a repository convention conflicts with this fixture.

## Official references

- Gitea “Upgrade from an old Gitea”: https://docs.gitea.com/installation/upgrade-from-gitea/
- Gitea “Backup and Restore”: https://docs.gitea.com/administration/backup-and-restore/
- Gitea “Database Preparation”: https://docs.gitea.com/installation/database-prep/

## 通过 Nexus-Ops 执行现有 Runbook

Nexus-Ops task 不重写升级步骤。Workflow 以自身文件目录作为相对 `working_dir` 的解析基准，再调用现有 `./run.sh baseline`。下面的相对命令从 repository root 发出仅为方便；nexus-server 进程可以从任意目录启动：

```bash
./bin/nexus-server -config scenarios/nexus-ops-config.yaml
./bin/nexus-cli --no-color --server localhost:15151 \
  workflow submit scenarios/gitea-upgrade/workflow.yaml

./bin/nexus-cli --no-color --server localhost:15151 workflow status <workflow-id> --raw
./bin/nexus-cli --no-color --server localhost:15151 \
  workflow attempts <workflow-id> gitea-upgrade-runbook --raw
./bin/nexus-cli --no-color --server localhost:15151 \
  workflow logs <attempt-id> --limit 100 --forward
```

Workflow 提交时会把 Task `working_dir` 冻结为 server 可见的绝对路径，local executor 通过子进程 `cwd` 使用该路径，不再继承 nexus-server 的启动目录。Workflow 只增加持久化的 Workflow/Attempt 状态、exit result 和 stdout/stderr 查询，Gitea 版本、backup、migration 与 validation 语义仍完全由 `run.sh` 负责。
