-- 0005_task_execution_context.sql
-- 提交时冻结 Task 局部工作目录和环境变量；旧定义保持空执行上下文。

ALTER TABLE workflow_task_definitions
	ADD COLUMN working_dir VARCHAR(4096) NOT NULL DEFAULT '' AFTER image,
	ADD COLUMN env_json JSON NULL AFTER working_dir;
