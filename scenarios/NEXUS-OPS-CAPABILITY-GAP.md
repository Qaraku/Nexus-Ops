# Nexus-Ops Capability Gap

以下缺口来自 Gitea 和 Miniflux reference procedure 的实际输入、文件、外部副作用和失败状态；本轮只记录，不实现解决方案。

- 当前 workflow submission 没有 scenario 所需的参数/secret 输入契约；脚本只能使用本地固定值和环境变量。
- task 之间不能消费上一步的结构化结果，例如 backup artifact 路径、manifest、expected Git HEAD、database schema/version 或 extension owner。
- task 之间没有共享 generated files / named artifact 的 runtime contract；scenario 只能依赖宿主机目录和 Docker named volumes。
- 没有把外部副作用、artifact provenance、backup verification evidence 与 task result 绑定的通用模型。
- 没有 operator action / approval / challenge channel，无法在 backup verification 失败、migration 进入不可逆状态或 fixture 与官方事实不一致时暂停等待人工决定。
- 没有针对“失败后数据库可能已经部分迁移、旧版本不可安全重启”的显式 recovery state；本轮只能在 manifest、日志和文档中记录。
- 没有 generic remote service/database backup/restore executor；本轮使用 scenario-specific Shell、Docker CLI、Git CLI 和 PostgreSQL CLI。
- host-side runbook 不能直接运行在当前 Docker server image 内：该 image 没有 Bash，也没有 repository checkout；真实接入仍需使用可访问宿主机 Docker daemon 的 local executor profile，但 Task `working_dir` 已消除对 nexus-server 启动目录的依赖。本轮没有为此添加通用 Workspace 或新的 executor subsystem。

本轮不增加 Inputs、Outputs、Workspace、Artifact subsystem、manual retry、rerun、reconciliation、automatic rollback、Operation DSL、remote SSH executor 或 Codex integration。
