# Real OSS operational workloads

本目录只建立外部 workload baseline，不实现新的 Nexus-Ops runtime feature。

## 不用 Nexus-Ops 时，operator / Shell / Codex 要做什么

一个真实 operator、Shell 或 Codex 至少需要：

1. 选择并确认真实 release image/tag、数据库版本、升级路径和兼容性事实。
2. 创建隔离且可销毁的服务和数据库环境，确认不会碰到 Nexus-Ops 自己的持久化数据。
3. 启动旧版本，等待 ready，创建足够真实的业务数据。
4. 记录升级前 invariant：版本、账号、业务对象、Git refs/content、关键文件或 extension ownership。
5. 在备份前停止会同时改变数据库、文件和 repository 的服务。
6. 使用数据库 native dump，并分别备份应用数据、repositories、configuration 和 manifest。
7. 将 dump restore 到 disposable database，查询关键记录；解包 archive；对 Git repository 执行 `git fsck` 并比较 HEAD。只有“backup proven usable”才允许升级。
8. 准备新版本并启动真实 migration；记录 migration 的副作用和失败状态。
9. 等待新服务 ready，确认 running version 和升级前 invariant。
10. 如果 migration 失败，保留日志、数据库和备份，不能假设旧版本可安全重启，也不能把失败伪装成成功；由 operator 决定修复、恢复或停止。

**Shell currently can perform the happy path.** 这两个 scenario 的脚本就是可重复的 reference procedure；本轮不预设 Nexus-Ops 已经比正确 Shell runbook 更好。

## Workloads

- [Gitea upgrade](./gitea-upgrade/README.md)：真实 Gitea 1.26.4 → 1.27.0 有状态升级，含 PostgreSQL native backup、repository `git fsck`、真实 Git commits、Issue 和 APP_DATA_PATH marker。
- [Miniflux upgrade](./miniflux-upgrade/README.md)：真实 Miniflux 2.2.13 → 2.2.14 control upgrade，以及 PostgreSQL hstore ownership migration failure。

## Nexus-Ops 托管验证

使用 host-local profile 启动 `nexus-server` 后，可用一个 CLI glue 脚本依次提交并校验 Gitea success、Miniflux control success 和 Miniflux real failure。server 的启动目录不再影响 Runbook；CLI 会把 workflow 文件目录作为相对 `working_dir` 的解析基准：

```bash
./bin/nexus-server -config scenarios/nexus-ops-config.yaml
./scenarios/verify-nexus-runbooks.sh all
```

Gitea / Miniflux Task 均以各自 workflow 文件目录为 `working_dir` 并只调用 `./run.sh`。Miniflux failure 的 `MINIFLUX_PROPAGATE_MIGRATION_FAILURE=1` 由 Task `env` 声明，不再内联在 Shell 命令中。

该脚本只负责 submit、轮询、Attempt/log 查询与断言；upgrade/migration 业务逻辑仍只存在于两个 scenario 的 `run.sh` 中。临时证据写入被忽略的 `scenarios/.nexus-verification/`。

## Nexus-Ops capability gap

见 [Nexus-Ops Capability Gap](./NEXUS-OPS-CAPABILITY-GAP.md)。该文件只记录真实 workload 暴露的缺口，本轮不实现解决方案。
