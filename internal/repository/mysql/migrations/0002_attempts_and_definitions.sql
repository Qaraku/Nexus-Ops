-- 0002_attempts_and_definitions.sql
-- 为工作流定义快照、任务执行 attempt 和按 attempt 归属的日志补齐持久化事实。

CREATE TABLE IF NOT EXISTS workflow_definitions (
	workflow_id VARCHAR(64) NOT NULL,
	definition_hash CHAR(64) NOT NULL,
	source_yaml MEDIUMBLOB NOT NULL,
	created_at DATETIME(3) NOT NULL,
	PRIMARY KEY (workflow_id),
	CONSTRAINT fk_workflow_definitions_workflow
		FOREIGN KEY (workflow_id) REFERENCES workflows (workflow_id)
		ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='提交时冻结的工作流定义快照';

CREATE TABLE IF NOT EXISTS workflow_task_definitions (
	workflow_id VARCHAR(64) NOT NULL,
	task_id VARCHAR(128) NOT NULL,
	script MEDIUMTEXT NOT NULL,
	timeout_ns BIGINT NULL,
	PRIMARY KEY (workflow_id, task_id),
	CONSTRAINT fk_task_definitions_workflow
		FOREIGN KEY (workflow_id) REFERENCES workflow_definitions (workflow_id)
		ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='恢复 DAG 所需的规范化任务定义';

CREATE TABLE IF NOT EXISTS workflow_task_dependencies (
	workflow_id VARCHAR(64) NOT NULL,
	task_id VARCHAR(128) NOT NULL,
	depends_on_task_id VARCHAR(128) NOT NULL,
	PRIMARY KEY (workflow_id, task_id, depends_on_task_id),
	CONSTRAINT fk_task_dependencies_task
		FOREIGN KEY (workflow_id, task_id) REFERENCES workflow_task_definitions (workflow_id, task_id)
		ON DELETE CASCADE,
	CONSTRAINT fk_task_dependencies_parent
		FOREIGN KEY (workflow_id, depends_on_task_id) REFERENCES workflow_task_definitions (workflow_id, task_id)
		ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='任务依赖边';

CREATE TABLE IF NOT EXISTS workflow_task_attempts (
	attempt_id VARCHAR(64) NOT NULL,
	workflow_id VARCHAR(64) NOT NULL,
	task_id VARCHAR(128) NOT NULL,
	attempt_number INT UNSIGNED NOT NULL,
	status VARCHAR(32) NOT NULL,
	failure_kind VARCHAR(64) NOT NULL DEFAULT '',
	error_summary MEDIUMTEXT NULL,
	output MEDIUMTEXT NULL,
	exit_code INT NULL,
	exit_signal VARCHAR(64) NULL,
	engine_instance_id VARCHAR(96) NOT NULL,
	log_reference VARCHAR(255) NOT NULL,
	version BIGINT UNSIGNED NOT NULL DEFAULT 1,
	created_at DATETIME(3) NOT NULL,
	started_at DATETIME(3) NULL,
	finished_at DATETIME(3) NULL,
	recovered_at DATETIME(3) NULL,
	recovery_reason MEDIUMTEXT NULL,
	updated_at DATETIME(3) NOT NULL,
	active_slot TINYINT GENERATED ALWAYS AS (
		CASE WHEN status IN ('LAUNCH_PENDING', 'RUNNING') THEN 1 ELSE NULL END
	) STORED,
	PRIMARY KEY (attempt_id),
	UNIQUE KEY uq_task_attempt_number (workflow_id, task_id, attempt_number),
	UNIQUE KEY uq_task_active_attempt (workflow_id, task_id, active_slot),
	KEY idx_attempts_workflow_status (workflow_id, status, updated_at),
	KEY idx_attempts_engine_status (engine_instance_id, status),
	CONSTRAINT fk_task_attempts_task
		FOREIGN KEY (workflow_id, task_id) REFERENCES workflow_tasks (workflow_id, task_id)
		ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='每次真实任务执行的持久化事实';

ALTER TABLE workflow_task_logs
	ADD COLUMN attempt_id VARCHAR(64) NULL AFTER task_id;

ALTER TABLE workflow_task_logs
	ADD KEY idx_task_logs_attempt_time (attempt_id, occurred_at, id);

ALTER TABLE workflow_task_logs
	ADD CONSTRAINT fk_task_logs_attempt
		FOREIGN KEY (attempt_id) REFERENCES workflow_task_attempts (attempt_id)
		ON DELETE SET NULL;
