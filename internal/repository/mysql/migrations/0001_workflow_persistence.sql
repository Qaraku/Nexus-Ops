-- 0001_workflow_persistence.sql
-- 目标：为工作流主状态、任务快照、任务日志建立 MySQL(InnoDB) 持久化表结构。
-- 说明：
-- 1) 所有主表均使用 InnoDB，依赖行级锁保证并发写安全。
-- 2) version 字段用于乐观锁，更新时应带条件: WHERE version = ?。
-- 3) DATETIME(3) 统一毫秒精度，便于跨系统排障与对账。

CREATE TABLE IF NOT EXISTS workflows (
	workflow_id VARCHAR(64) NOT NULL COMMENT '工作流ID，业务主键',
	status VARCHAR(32) NOT NULL COMMENT 'PENDING/RUNNING/SUCCEEDED/FAILED/CANCELLED',
	error_message TEXT NULL COMMENT '工作流失败原因',
	version BIGINT UNSIGNED NOT NULL DEFAULT 1 COMMENT '乐观锁版本号',
	submitted_at DATETIME(3) NOT NULL COMMENT '工作流提交时间',
	started_at DATETIME(3) NULL COMMENT '工作流开始执行时间',
	finished_at DATETIME(3) NULL COMMENT '工作流结束时间',
	created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '记录创建时间',
	updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3) COMMENT '记录更新时间',
	PRIMARY KEY (workflow_id),
	KEY idx_workflows_status_updated (status, updated_at),
	KEY idx_workflows_submitted_at (submitted_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='工作流主状态表';

CREATE TABLE IF NOT EXISTS workflow_tasks (
	workflow_id VARCHAR(64) NOT NULL COMMENT '所属工作流ID',
	task_id VARCHAR(128) NOT NULL COMMENT '任务ID',
	status VARCHAR(32) NOT NULL COMMENT 'PENDING/RUNNING/SUCCEEDED/FAILED',
	current_step VARCHAR(64) NOT NULL DEFAULT '' COMMENT '当前步骤，如start/tool/finish/error',
	output MEDIUMTEXT NULL COMMENT '任务输出摘要',
	error_message MEDIUMTEXT NULL COMMENT '任务错误信息',
	version BIGINT UNSIGNED NOT NULL DEFAULT 1 COMMENT '乐观锁版本号',
	started_at DATETIME(3) NULL COMMENT '任务开始执行时间',
	finished_at DATETIME(3) NULL COMMENT '任务结束时间',
	created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '记录创建时间',
	updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3) COMMENT '记录更新时间',
	PRIMARY KEY (workflow_id, task_id),
	KEY idx_workflow_tasks_status (workflow_id, status),
	KEY idx_workflow_tasks_updated (workflow_id, updated_at),
	CONSTRAINT fk_workflow_tasks_workflow
		FOREIGN KEY (workflow_id) REFERENCES workflows (workflow_id)
		ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='任务最新状态快照表';

CREATE TABLE IF NOT EXISTS workflow_task_logs (
	id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '自增日志ID',
	workflow_id VARCHAR(64) NOT NULL COMMENT '所属工作流ID',
	task_id VARCHAR(128) NOT NULL COMMENT '任务ID',
	step VARCHAR(64) NOT NULL COMMENT '步骤标识',
	content MEDIUMTEXT NOT NULL COMMENT '日志内容',
	tool_call VARCHAR(255) NOT NULL DEFAULT '' COMMENT '调用工具名',
	occurred_at DATETIME(3) NOT NULL COMMENT '业务事件发生时间',
	created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '落库时间',
	PRIMARY KEY (id),
	KEY idx_task_logs_workflow_time (workflow_id, occurred_at, id),
	KEY idx_task_logs_task_time (workflow_id, task_id, occurred_at, id),
	CONSTRAINT fk_task_logs_workflow
		FOREIGN KEY (workflow_id) REFERENCES workflows (workflow_id)
		ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='任务执行日志明细表';
