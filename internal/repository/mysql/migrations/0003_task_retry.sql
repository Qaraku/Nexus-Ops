-- 0003_task_retry.sql
-- 任务级保守重试：等待计划是数据库事实，内存 timer 仅负责唤醒。

ALTER TABLE workflows
	ADD COLUMN deadline_at DATETIME(3) NULL AFTER finished_at;

ALTER TABLE workflow_tasks
	ADD COLUMN next_run_at DATETIME(3) NULL AFTER finished_at,
	ADD COLUMN next_attempt_number INT UNSIGNED NOT NULL DEFAULT 0 AFTER next_run_at,
	ADD COLUMN retry_failure_kind VARCHAR(64) NOT NULL DEFAULT '' AFTER next_attempt_number,
	ADD COLUMN retry_delay_ns BIGINT NOT NULL DEFAULT 0 AFTER retry_failure_kind,
	ADD KEY idx_workflow_tasks_retry_due (status, next_run_at, workflow_id);

ALTER TABLE workflow_task_definitions
	ADD COLUMN retry_max_attempts INT UNSIGNED NULL AFTER timeout_ns,
	ADD COLUMN retry_initial_backoff_ns BIGINT NULL AFTER retry_max_attempts,
	ADD COLUMN retry_max_backoff_ns BIGINT NULL AFTER retry_initial_backoff_ns,
	ADD COLUMN retry_multiplier DOUBLE NULL AFTER retry_max_backoff_ns,
	ADD COLUMN retry_jitter DOUBLE NULL AFTER retry_multiplier,
	ADD COLUMN retry_on_json JSON NULL AFTER retry_jitter,
	ADD COLUMN retry_exit_codes_json JSON NULL AFTER retry_on_json;
