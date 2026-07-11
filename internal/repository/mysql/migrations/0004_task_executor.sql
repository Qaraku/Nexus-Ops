-- 0004_task_executor.sql
-- 提交时冻结任务执行后端与 Docker 镜像；旧定义按 local 保持兼容。

ALTER TABLE workflow_task_definitions
	ADD COLUMN executor VARCHAR(32) NOT NULL DEFAULT 'local' AFTER script,
	ADD COLUMN image VARCHAR(255) NOT NULL DEFAULT '' AFTER executor,
	ADD KEY idx_task_definitions_executor (executor);
