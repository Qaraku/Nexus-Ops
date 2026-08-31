package mysql

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	mysqlDriver "github.com/go-sql-driver/mysql"

	"github.com/nexus-ops/nexus-ops/internal/repository"
	"github.com/nexus-ops/nexus-ops/pkg/types"
)

const (
	defaultTaskLogLimit      = 500
	defaultWorkflowListLimit = 100
)

var (
	errNilDB       = errors.New("mysql store: nil db")
	errEmptyDSN    = errors.New("mysql store: empty dsn")
	errNilTxFunc   = errors.New("mysql store: nil transaction function")
	errStoreClosed = errors.New("mysql store: store already closed")
)

// 关键 SQL 统一集中定义，避免分散硬编码导致维护困难。
const (
	queryCreateWorkflow = `
INSERT INTO workflows (
	workflow_id, status, error_message, version,
	submitted_at, started_at, finished_at, deadline_at,
	created_at, updated_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`

	querySelectWorkflowByID = `
SELECT
	workflow_id, status, error_message, version,
	submitted_at, started_at, finished_at, deadline_at,
	created_at, updated_at
FROM workflows
WHERE workflow_id = ?`

	queryListWorkflows = `
SELECT
	workflow_id, status, error_message, version,
	submitted_at, started_at, finished_at, deadline_at,
	created_at, updated_at
FROM workflows
ORDER BY submitted_at DESC, workflow_id DESC
LIMIT ?`

	// 使用 version 乐观锁更新工作流状态。
	// 只有当 workflow_id + version 同时匹配时才会更新成功，从而避免并发覆盖。
	queryTransitionWorkflowStatus = `
UPDATE workflows
SET
	status = ?,
	error_message = ?,
	started_at = CASE WHEN ? IS NULL THEN started_at ELSE ? END,
	finished_at = CASE WHEN ? IS NULL THEN finished_at ELSE ? END,
	version = version + 1,
	updated_at = ?
WHERE workflow_id = ? AND version = ?`

	queryWorkflowExists = `
SELECT 1 FROM workflows WHERE workflow_id = ?`

	queryUpsertTask = `
INSERT INTO workflow_tasks (
	workflow_id, task_id, status, current_step,
	output, error_message, version,
	started_at, finished_at, next_run_at, next_attempt_number,
	retry_failure_kind, retry_delay_ns,
	created_at, updated_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON DUPLICATE KEY UPDATE
	status = VALUES(status),
	current_step = VALUES(current_step),
	output = VALUES(output),
	error_message = VALUES(error_message),
	started_at = COALESCE(workflow_tasks.started_at, VALUES(started_at)),
	finished_at = VALUES(finished_at),
	next_run_at = VALUES(next_run_at),
	next_attempt_number = VALUES(next_attempt_number),
	retry_failure_kind = VALUES(retry_failure_kind),
	retry_delay_ns = VALUES(retry_delay_ns),
	version = workflow_tasks.version + 1,
	updated_at = VALUES(updated_at)`

	querySelectTaskByID = `
SELECT
	workflow_id, task_id, status, current_step,
	output, error_message, version,
	started_at, finished_at, next_run_at, next_attempt_number,
	retry_failure_kind, retry_delay_ns,
	created_at, updated_at
FROM workflow_tasks
WHERE workflow_id = ? AND task_id = ?`

	// 任务状态更新同样使用乐观锁版本条件，防止多个执行分支交叉写入。
	queryTransitionTaskStatus = `
UPDATE workflow_tasks
SET
	status = ?,
	current_step = ?,
	output = ?,
	error_message = ?,
	started_at = CASE WHEN ? IS NULL THEN started_at ELSE ? END,
	finished_at = CASE WHEN ? IS NULL THEN finished_at ELSE ? END,
	next_run_at = ?,
	next_attempt_number = ?,
	retry_failure_kind = ?,
	retry_delay_ns = ?,
	version = version + 1,
	updated_at = ?
WHERE workflow_id = ? AND task_id = ? AND version = ?`

	queryTaskExists = `
SELECT 1 FROM workflow_tasks WHERE workflow_id = ? AND task_id = ?`

	queryCreateTaskLog = `
INSERT INTO workflow_task_logs (
	workflow_id, task_id, attempt_id, step, content, tool_call,
	occurred_at, created_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`

	querySelectWorkflowTasks = `
SELECT
	workflow_id, task_id, status, current_step,
	output, error_message, version,
	started_at, finished_at, next_run_at, next_attempt_number,
	retry_failure_kind, retry_delay_ns,
	created_at, updated_at
FROM workflow_tasks
WHERE workflow_id = ?
ORDER BY task_id ASC`

	queryListTaskLogs = `
SELECT
	id, workflow_id, task_id, attempt_id, step, content, tool_call,
	occurred_at, created_at
FROM workflow_task_logs
WHERE workflow_id = ?
ORDER BY occurred_at ASC, id ASC
LIMIT ?`

	queryCreateWorkflowDefinition = `
INSERT INTO workflow_definitions (
	workflow_id, definition_hash, source_yaml, created_at
) VALUES (?, ?, ?, ?)`

	queryCreateWorkflowTaskDefinition = `
	INSERT INTO workflow_task_definitions (
		workflow_id, task_id, script, executor, image, working_dir, env_json, timeout_ns,
		retry_max_attempts, retry_initial_backoff_ns, retry_max_backoff_ns,
		retry_multiplier, retry_jitter, retry_on_json, retry_exit_codes_json
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`

	queryCreateWorkflowTaskDependency = `
INSERT INTO workflow_task_dependencies (
	workflow_id, task_id, depends_on_task_id
) VALUES (?, ?, ?)`

	querySelectWorkflowDefinition = `
SELECT workflow_id, definition_hash, source_yaml, created_at
FROM workflow_definitions
WHERE workflow_id = ?`

	querySelectWorkflowTaskDefinitions = `
	SELECT workflow_id, task_id, script, executor, image, working_dir, env_json, timeout_ns,
		retry_max_attempts, retry_initial_backoff_ns, retry_max_backoff_ns,
	retry_multiplier, retry_jitter, retry_on_json, retry_exit_codes_json
FROM workflow_task_definitions
WHERE workflow_id = ?
ORDER BY task_id ASC`

	querySelectWorkflowTaskDependencies = `
SELECT task_id, depends_on_task_id
FROM workflow_task_dependencies
WHERE workflow_id = ?
ORDER BY task_id ASC, depends_on_task_id ASC`

	queryCreateTaskAttempt = `
INSERT INTO workflow_task_attempts (
	attempt_id, workflow_id, task_id, attempt_number,
	status, failure_kind, error_summary, output,
	exit_code, exit_signal, engine_instance_id, log_reference,
	version, created_at, started_at, finished_at,
	recovered_at, recovery_reason, updated_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`

	querySelectTaskAttemptByID = `
SELECT
	attempt_id, workflow_id, task_id, attempt_number,
	status, failure_kind, error_summary, output,
	exit_code, exit_signal, engine_instance_id, log_reference,
	version, created_at, started_at, finished_at,
	recovered_at, recovery_reason, updated_at
FROM workflow_task_attempts
WHERE attempt_id = ?`

	queryListTaskAttempts = `
SELECT
	attempt_id, workflow_id, task_id, attempt_number,
	status, failure_kind, error_summary, output,
	exit_code, exit_signal, engine_instance_id, log_reference,
	version, created_at, started_at, finished_at,
	recovered_at, recovery_reason, updated_at
FROM workflow_task_attempts
WHERE workflow_id = ? AND task_id = ?
ORDER BY attempt_number ASC`

	queryListActiveTaskAttempts = `
SELECT
	attempt_id, workflow_id, task_id, attempt_number,
	status, failure_kind, error_summary, output,
	exit_code, exit_signal, engine_instance_id, log_reference,
	version, created_at, started_at, finished_at,
	recovered_at, recovery_reason, updated_at
FROM workflow_task_attempts
WHERE workflow_id = ? AND status IN ('LAUNCH_PENDING', 'RUNNING')
ORDER BY task_id ASC, attempt_number ASC`

	queryTransitionTaskAttempt = `
UPDATE workflow_task_attempts
SET
	status = ?,
	failure_kind = ?,
	error_summary = ?,
	output = ?,
	exit_code = ?,
	exit_signal = ?,
	started_at = CASE WHEN ? IS NULL THEN started_at ELSE ? END,
	finished_at = CASE WHEN ? IS NULL THEN finished_at ELSE ? END,
	recovered_at = CASE WHEN ? IS NULL THEN recovered_at ELSE ? END,
	recovery_reason = ?,
	version = version + 1,
	updated_at = ?
WHERE attempt_id = ? AND version = ?`

	queryListTaskAttemptLogsForward = `
SELECT
	id, workflow_id, task_id, attempt_id, step, content, tool_call,
	occurred_at, created_at
FROM workflow_task_logs
WHERE attempt_id = ?
ORDER BY occurred_at ASC, id ASC
LIMIT ?`

	queryListTaskAttemptLogsForwardAfter = `
SELECT
	id, workflow_id, task_id, attempt_id, step, content, tool_call,
	occurred_at, created_at
FROM workflow_task_logs
WHERE attempt_id = ?
	AND (occurred_at > ? OR (occurred_at = ? AND id > ?))
ORDER BY occurred_at ASC, id ASC
LIMIT ?`

	queryListTaskAttemptLogsBackward = `
SELECT
	id, workflow_id, task_id, attempt_id, step, content, tool_call,
	occurred_at, created_at
FROM workflow_task_logs
WHERE attempt_id = ?
ORDER BY occurred_at DESC, id DESC
LIMIT ?`

	queryListTaskAttemptLogsBackwardBefore = `
SELECT
	id, workflow_id, task_id, attempt_id, step, content, tool_call,
	occurred_at, created_at
FROM workflow_task_logs
WHERE attempt_id = ?
	AND (occurred_at < ? OR (occurred_at = ? AND id < ?))
ORDER BY occurred_at DESC, id DESC
LIMIT ?`

	queryListRecoverableWorkflows = `
SELECT
	workflow_id, status, error_message, version,
	submitted_at, started_at, finished_at, deadline_at,
	created_at, updated_at
FROM workflows
WHERE status IN ('PENDING', 'RUNNING')
ORDER BY submitted_at ASC, workflow_id ASC`
)

// Option 用于扩展 Store 的构造参数。
type Option func(*Store)

// WithDefaultTaskLogLimit 设置 ListTaskLogs 的默认限制。
func WithDefaultTaskLogLimit(limit int) Option {
	return func(s *Store) {
		if limit > 0 {
			s.defaultTaskLogLimit = limit
		}
	}
}

// WithNowFunc 允许注入时钟函数，便于测试稳定断言时间字段。
func WithNowFunc(nowFn func() time.Time) Option {
	return func(s *Store) {
		if nowFn != nil {
			s.now = nowFn
		}
	}
}

// Store 是 repository.Store 在 MySQL(InnoDB) 上的实现。
// database/sql 的连接池本身是并发安全的，这里额外使用互斥锁保护 Close 生命周期。
type Store struct {
	db *sql.DB

	mu     sync.RWMutex
	closed bool

	defaultTaskLogLimit int
	now                 func() time.Time
}

// txStore 封装事务内写操作，避免业务层直接依赖 *sql.Tx。
type txStore struct {
	store *Store
	tx    *sql.Tx
}

// 确保接口实现完整。
var _ repository.Store = (*Store)(nil)

// Open 使用 MySQL DSN 打开数据库并返回 Store。
// 这里强制 parseTime=true，确保 DATETIME 可直接扫描到 time.Time。
func Open(dsn string, opts ...Option) (*Store, error) {
	if dsn == "" {
		return nil, errEmptyDSN
	}

	cfg, err := mysqlDriver.ParseDSN(dsn)
	if err != nil {
		return nil, fmt.Errorf("mysql store: parse dsn: %w", err)
	}
	cfg.ParseTime = true

	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		return nil, fmt.Errorf("mysql store: open db: %w", err)
	}

	store, err := New(db, opts...)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := applyMigrations(context.Background(), db); err != nil {
		_ = db.Close()
		return nil, err
	}

	return store, nil
}

// New 基于已有 *sql.DB 构建 Store，便于测试时注入 mock DB。
func New(db *sql.DB, opts ...Option) (*Store, error) {
	if db == nil {
		return nil, errNilDB
	}

	s := &Store{
		db:                  db,
		defaultTaskLogLimit: defaultTaskLogLimit,
		now: func() time.Time {
			return time.Now().UTC()
		},
	}

	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}

	if s.now == nil {
		s.now = func() time.Time { return time.Now().UTC() }
	}
	if s.defaultTaskLogLimit <= 0 {
		s.defaultTaskLogLimit = defaultTaskLogLimit
	}

	return s, nil
}

// Ping 验证数据库连通性。
func (s *Store) Ping(ctx context.Context) error {
	if err := s.ensureOpen(); err != nil {
		return err
	}
	if err := s.db.PingContext(ctx); err != nil {
		return fmt.Errorf("mysql store: ping: %w", err)
	}
	return nil
}

// Close 关闭底层连接池。
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil
	}
	s.closed = true

	if err := s.db.Close(); err != nil {
		return fmt.Errorf("mysql store: close db: %w", err)
	}
	return nil
}

// RunInTx 在单个事务中执行闭包。
// 核心设计：
// 1) fn 返回错误时回滚；
// 2) fn 成功才提交；
// 3) panic 时回滚后继续抛出，避免吞掉调用栈。
func (s *Store) RunInTx(ctx context.Context, fn func(context.Context, repository.TxStore) error) (err error) {
	if err := s.ensureOpen(); err != nil {
		return err
	}
	if fn == nil {
		return errNilTxFunc
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("mysql store: begin tx: %w", err)
	}

	defer func() {
		if p := recover(); p != nil {
			_ = tx.Rollback()
			panic(p)
		}
	}()

	if err = fn(ctx, &txStore{store: s, tx: tx}); err != nil {
		if rbErr := tx.Rollback(); rbErr != nil && !errors.Is(rbErr, sql.ErrTxDone) {
			return fmt.Errorf("mysql store: rollback tx: %w (original: %v)", rbErr, err)
		}
		return fmt.Errorf("mysql store: tx function: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("mysql store: commit tx: %w", err)
	}
	return nil
}

// CreateWorkflow 创建工作流主记录。
func (s *Store) CreateWorkflow(ctx context.Context, workflow repository.Workflow) error {
	if err := s.ensureOpen(); err != nil {
		return err
	}
	return s.createWorkflow(ctx, s.db, workflow)
}

// SaveWorkflow 保存工作流主记录。
// 该方法是 CreateWorkflow 的语义别名，便于业务侧表达。
func (s *Store) SaveWorkflow(ctx context.Context, workflow repository.Workflow) error {
	return s.CreateWorkflow(ctx, workflow)
}

// TransitionWorkflowStatus 以乐观锁方式更新工作流状态。
func (s *Store) TransitionWorkflowStatus(ctx context.Context, transition repository.WorkflowStatusTransition) (repository.Workflow, error) {
	if err := s.ensureOpen(); err != nil {
		return repository.Workflow{}, err
	}
	return s.transitionWorkflowStatus(ctx, s.db, transition)
}

// UpsertTask 写入/覆盖任务状态快照。
func (s *Store) UpsertTask(ctx context.Context, task repository.WorkflowTask) error {
	if err := s.ensureOpen(); err != nil {
		return err
	}
	return s.upsertTask(ctx, s.db, task)
}

func (s *Store) SaveWorkflowDefinition(ctx context.Context, definition repository.WorkflowDefinition) error {
	if err := s.ensureOpen(); err != nil {
		return err
	}
	return s.saveWorkflowDefinition(ctx, s.db, definition)
}

// TransitionTaskStatus 以乐观锁方式更新任务状态。
func (s *Store) TransitionTaskStatus(ctx context.Context, transition repository.TaskStatusTransition) (repository.WorkflowTask, error) {
	if err := s.ensureOpen(); err != nil {
		return repository.WorkflowTask{}, err
	}
	return s.transitionTaskStatus(ctx, s.db, transition)
}

func (s *Store) CreateTaskAttempt(ctx context.Context, attempt repository.TaskAttempt) error {
	if err := s.ensureOpen(); err != nil {
		return err
	}
	return s.createTaskAttempt(ctx, s.db, attempt)
}

func (s *Store) TransitionTaskAttempt(ctx context.Context, transition repository.TaskAttemptTransition) (repository.TaskAttempt, error) {
	if err := s.ensureOpen(); err != nil {
		return repository.TaskAttempt{}, err
	}
	return s.transitionTaskAttempt(ctx, s.db, transition)
}

// AppendTaskLog 追加任务执行日志。
func (s *Store) AppendTaskLog(ctx context.Context, log repository.TaskLog) error {
	if err := s.ensureOpen(); err != nil {
		return err
	}
	return s.appendTaskLog(ctx, s.db, log)
}

// GetWorkflow 查询单个工作流状态。
func (s *Store) GetWorkflow(ctx context.Context, workflowID string) (repository.Workflow, error) {
	if err := s.ensureOpen(); err != nil {
		return repository.Workflow{}, err
	}
	return s.getWorkflowByID(ctx, s.db, workflowID)
}

// GetWorkflowTasks 查询工作流下的全部任务快照。
func (s *Store) GetWorkflowTasks(ctx context.Context, workflowID string) ([]repository.WorkflowTask, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.getWorkflowTasksByWorkflowID(ctx, s.db, workflowID)
}

func (s *Store) GetWorkflowDefinition(ctx context.Context, workflowID string) (repository.WorkflowDefinition, error) {
	if err := s.ensureOpen(); err != nil {
		return repository.WorkflowDefinition{}, err
	}
	return s.getWorkflowDefinition(ctx, s.db, workflowID)
}

// GetWorkflowSnapshot 在只读事务中同时读取工作流主状态和任务快照。
// 这么做的目的是保证同一次状态查询读取到一致视图，避免“主状态与任务列表时点不一致”。
func (s *Store) GetWorkflowSnapshot(ctx context.Context, workflowID string) (snapshot repository.WorkflowSnapshot, err error) {
	if err := s.ensureOpen(); err != nil {
		return repository.WorkflowSnapshot{}, err
	}
	if workflowID == "" {
		return repository.WorkflowSnapshot{}, errors.New("mysql store: empty workflow id")
	}

	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return repository.WorkflowSnapshot{}, fmt.Errorf("mysql store: begin readonly tx: %w", err)
	}

	defer func() {
		if p := recover(); p != nil {
			_ = tx.Rollback()
			panic(p)
		}
	}()

	workflow, err := s.getWorkflowByID(ctx, tx, workflowID)
	if err != nil {
		_ = tx.Rollback()
		return repository.WorkflowSnapshot{}, err
	}

	tasks, err := s.getWorkflowTasksByWorkflowID(ctx, tx, workflowID)
	if err != nil {
		_ = tx.Rollback()
		return repository.WorkflowSnapshot{}, err
	}

	if err := tx.Commit(); err != nil {
		return repository.WorkflowSnapshot{}, fmt.Errorf("mysql store: commit readonly tx: %w", err)
	}

	return repository.WorkflowSnapshot{Workflow: workflow, Tasks: tasks}, nil
}

// ListWorkflows 查询最近的工作流记录（按提交时间倒序）。
func (s *Store) ListWorkflows(ctx context.Context, limit int) ([]repository.Workflow, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = defaultWorkflowListLimit
	}

	rows, err := s.db.QueryContext(ctx, queryListWorkflows, limit)
	if err != nil {
		return nil, fmt.Errorf("mysql store: list workflows: %w", err)
	}
	defer rows.Close()

	workflows := make([]repository.Workflow, 0, limit)
	for rows.Next() {
		workflow, scanErr := scanWorkflowRow(rows.Scan)
		if scanErr != nil {
			return nil, fmt.Errorf("mysql store: scan workflow row: %w", scanErr)
		}
		workflows = append(workflows, workflow)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("mysql store: iterate workflow rows: %w", err)
	}

	return workflows, nil
}

func (s *Store) ListRecoverableWorkflows(ctx context.Context) ([]repository.Workflow, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, queryListRecoverableWorkflows)
	if err != nil {
		return nil, fmt.Errorf("mysql store: list recoverable workflows: %w", err)
	}
	defer rows.Close()
	workflows := make([]repository.Workflow, 0)
	for rows.Next() {
		workflow, scanErr := scanWorkflowRow(rows.Scan)
		if scanErr != nil {
			return nil, fmt.Errorf("mysql store: scan recoverable workflow: %w", scanErr)
		}
		workflows = append(workflows, workflow)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("mysql store: iterate recoverable workflows: %w", err)
	}
	return workflows, nil
}

func (s *Store) GetTaskAttempt(ctx context.Context, attemptID string) (repository.TaskAttempt, error) {
	if err := s.ensureOpen(); err != nil {
		return repository.TaskAttempt{}, err
	}
	return s.getTaskAttemptByID(ctx, s.db, attemptID)
}

func (s *Store) ListTaskAttempts(ctx context.Context, workflowID, taskID string) ([]repository.TaskAttempt, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.listTaskAttempts(ctx, s.db, workflowID, taskID)
}

func (s *Store) ListActiveTaskAttempts(ctx context.Context, workflowID string) ([]repository.TaskAttempt, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.listActiveTaskAttempts(ctx, s.db, workflowID)
}

// ListTaskLogs 按时间升序分页查询任务日志。
func (s *Store) ListTaskLogs(ctx context.Context, workflowID string, limit int) ([]repository.TaskLog, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	if workflowID == "" {
		return nil, errors.New("mysql store: empty workflow id")
	}
	if limit <= 0 {
		limit = s.defaultTaskLogLimit
	}

	return s.listTaskLogs(ctx, queryListTaskLogs, workflowID, limit)
}

func (s *Store) ListTaskAttemptLogs(ctx context.Context, attemptID string, limit int) ([]repository.TaskLog, error) {
	page, err := s.QueryTaskAttemptLogs(ctx, attemptID, repository.TaskLogQuery{
		Limit:     limit,
		Direction: repository.TaskLogDirectionForward,
	})
	if err != nil {
		return nil, err
	}
	return page.Logs, nil
}

// QueryTaskAttemptLogs implements repository.Store log pagination for MySQL.
// It translates direction and cursor into the corresponding ordered SQL query.
func (s *Store) QueryTaskAttemptLogs(ctx context.Context, attemptID string, query repository.TaskLogQuery) (repository.TaskLogPage, error) {
	if err := s.ensureOpen(); err != nil {
		return repository.TaskLogPage{}, err
	}
	if attemptID == "" {
		return repository.TaskLogPage{}, errors.New("mysql store: empty attempt id")
	}
	if query.Limit <= 0 {
		query.Limit = s.defaultTaskLogLimit
	}
	if query.Direction == "" {
		query.Direction = repository.TaskLogDirectionBackward
	}
	if query.Direction != repository.TaskLogDirectionForward && query.Direction != repository.TaskLogDirectionBackward {
		return repository.TaskLogPage{}, fmt.Errorf("mysql store: invalid task log direction %q", query.Direction)
	}

	// Fetch one extra row only to determine whether another page exists.
	fetchLimit := query.Limit + 1
	var (
		sqlQuery string
		args     []any
	)
	if query.Direction == repository.TaskLogDirectionForward {
		if query.Cursor == nil {
			sqlQuery = queryListTaskAttemptLogsForward
			args = []any{attemptID, fetchLimit}
		} else {
			sqlQuery = queryListTaskAttemptLogsForwardAfter
			args = []any{attemptID, query.Cursor.OccurredAt, query.Cursor.OccurredAt, query.Cursor.ID, fetchLimit}
		}
	} else if query.Cursor == nil {
		sqlQuery = queryListTaskAttemptLogsBackward
		args = []any{attemptID, fetchLimit}
	} else {
		sqlQuery = queryListTaskAttemptLogsBackwardBefore
		args = []any{attemptID, query.Cursor.OccurredAt, query.Cursor.OccurredAt, query.Cursor.ID, fetchLimit}
	}

	logs, err := s.queryTaskLogs(ctx, sqlQuery, fetchLimit, args...)
	if err != nil {
		return repository.TaskLogPage{}, err
	}
	hasMore := len(logs) > query.Limit
	if hasMore {
		logs = logs[:query.Limit]
	}
	if query.Direction == repository.TaskLogDirectionBackward {
		// SQL reads newest-first; callers always receive each page oldest-first.
		slices.Reverse(logs)
	}

	page := repository.TaskLogPage{Logs: logs}
	if hasMore && len(logs) > 0 {
		boundary := logs[len(logs)-1]
		if query.Direction == repository.TaskLogDirectionBackward {
			boundary = logs[0]
		}
		page.NextCursor = &repository.TaskLogCursor{OccurredAt: boundary.OccurredAt, ID: boundary.ID}
	}
	return page, nil
}

// queryTaskLogs executes one selected task-log query and scans rows into repository models.
func (s *Store) queryTaskLogs(ctx context.Context, query string, capacity int, args ...any) ([]repository.TaskLog, error) {
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("mysql store: query task logs: %w", err)
	}
	defer rows.Close()

	logs := make([]repository.TaskLog, 0, capacity)
	for rows.Next() {
		var (
			log       repository.TaskLog
			attemptID sql.NullString
		)
		if err := rows.Scan(
			&log.ID,
			&log.WorkflowID,
			&log.TaskID,
			&attemptID,
			&log.Kind,
			&log.Content,
			&log.ToolCall,
			&log.OccurredAt,
			&log.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("mysql store: scan task log: %w", err)
		}
		if attemptID.Valid {
			log.AttemptID = attemptID.String
		}
		logs = append(logs, log)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("mysql store: iterate task logs: %w", err)
	}
	return logs, nil
}

func (s *Store) listTaskLogs(ctx context.Context, query, key string, limit int) ([]repository.TaskLog, error) {
	rows, err := s.db.QueryContext(ctx, query, key, limit)
	if err != nil {
		return nil, fmt.Errorf("mysql store: list task logs: %w", err)
	}
	defer rows.Close()

	logs := make([]repository.TaskLog, 0, limit)
	for rows.Next() {
		var (
			l         repository.TaskLog
			attemptID sql.NullString
		)
		if err := rows.Scan(
			&l.ID,
			&l.WorkflowID,
			&l.TaskID,
			&attemptID,
			&l.Kind,
			&l.Content,
			&l.ToolCall,
			&l.OccurredAt,
			&l.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("mysql store: scan task log: %w", err)
		}
		if attemptID.Valid {
			l.AttemptID = attemptID.String
		}
		logs = append(logs, l)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("mysql store: iterate task logs: %w", err)
	}

	return logs, nil
}

func (txs *txStore) CreateWorkflow(ctx context.Context, workflow repository.Workflow) error {
	return txs.store.createWorkflow(ctx, txs.tx, workflow)
}

func (txs *txStore) SaveWorkflow(ctx context.Context, workflow repository.Workflow) error {
	return txs.store.createWorkflow(ctx, txs.tx, workflow)
}

func (txs *txStore) TransitionWorkflowStatus(ctx context.Context, transition repository.WorkflowStatusTransition) (repository.Workflow, error) {
	return txs.store.transitionWorkflowStatus(ctx, txs.tx, transition)
}

func (txs *txStore) UpsertTask(ctx context.Context, task repository.WorkflowTask) error {
	return txs.store.upsertTask(ctx, txs.tx, task)
}

func (txs *txStore) SaveWorkflowDefinition(ctx context.Context, definition repository.WorkflowDefinition) error {
	return txs.store.saveWorkflowDefinition(ctx, txs.tx, definition)
}

func (txs *txStore) TransitionTaskStatus(ctx context.Context, transition repository.TaskStatusTransition) (repository.WorkflowTask, error) {
	return txs.store.transitionTaskStatus(ctx, txs.tx, transition)
}

func (txs *txStore) CreateTaskAttempt(ctx context.Context, attempt repository.TaskAttempt) error {
	return txs.store.createTaskAttempt(ctx, txs.tx, attempt)
}

func (txs *txStore) TransitionTaskAttempt(ctx context.Context, transition repository.TaskAttemptTransition) (repository.TaskAttempt, error) {
	return txs.store.transitionTaskAttempt(ctx, txs.tx, transition)
}

func (txs *txStore) AppendTaskLog(ctx context.Context, log repository.TaskLog) error {
	return txs.store.appendTaskLog(ctx, txs.tx, log)
}

type sqlExecutor interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func (s *Store) createWorkflow(ctx context.Context, exec sqlExecutor, workflow repository.Workflow) error {
	if workflow.WorkflowID == "" {
		return errors.New("mysql store: empty workflow id")
	}
	if workflow.Status == "" {
		workflow.Status = types.WorkflowPending
	}
	if workflow.Version == 0 {
		workflow.Version = 1
	}
	if workflow.SubmittedAt.IsZero() {
		workflow.SubmittedAt = s.now()
	}
	if workflow.CreatedAt.IsZero() {
		workflow.CreatedAt = workflow.SubmittedAt
	}
	if workflow.UpdatedAt.IsZero() {
		workflow.UpdatedAt = workflow.CreatedAt
	}

	_, err := exec.ExecContext(
		ctx,
		queryCreateWorkflow,
		workflow.WorkflowID,
		string(workflow.Status),
		workflow.Error,
		workflow.Version,
		workflow.SubmittedAt,
		workflow.StartedAt,
		workflow.FinishedAt,
		workflow.DeadlineAt,
		workflow.CreatedAt,
		workflow.UpdatedAt,
	)
	if err != nil {
		return fmt.Errorf("mysql store: create workflow %q: %w", workflow.WorkflowID, err)
	}

	return nil
}

func (s *Store) transitionWorkflowStatus(ctx context.Context, exec sqlExecutor, transition repository.WorkflowStatusTransition) (repository.Workflow, error) {
	if transition.WorkflowID == "" {
		return repository.Workflow{}, errors.New("mysql store: empty workflow id")
	}
	if transition.ToStatus == "" {
		return repository.Workflow{}, errors.New("mysql store: empty target workflow status")
	}
	if transition.UpdatedAt.IsZero() {
		transition.UpdatedAt = s.now()
	}

	current, err := s.getWorkflowByID(ctx, exec, transition.WorkflowID)
	if err != nil {
		return repository.Workflow{}, err
	}
	if current.Version != transition.ExpectedVersion {
		return repository.Workflow{}, repository.ErrVersionConflict
	}
	if err := repository.ValidateWorkflowStatusTransition(current.Status, transition.ToStatus); err != nil {
		return repository.Workflow{}, err
	}

	result, err := exec.ExecContext(
		ctx,
		queryTransitionWorkflowStatus,
		string(transition.ToStatus),
		transition.Error,
		transition.StartedAt,
		transition.StartedAt,
		transition.FinishedAt,
		transition.FinishedAt,
		transition.UpdatedAt,
		transition.WorkflowID,
		transition.ExpectedVersion,
	)
	if err != nil {
		return repository.Workflow{}, fmt.Errorf("mysql store: transition workflow %q: %w", transition.WorkflowID, err)
	}

	affected, err := result.RowsAffected()
	if err != nil {
		return repository.Workflow{}, fmt.Errorf("mysql store: transition workflow rows affected: %w", err)
	}
	if affected == 0 {
		exists, existsErr := s.workflowExists(ctx, exec, transition.WorkflowID)
		if existsErr != nil {
			return repository.Workflow{}, existsErr
		}
		if !exists {
			return repository.Workflow{}, repository.ErrWorkflowNotFound
		}
		return repository.Workflow{}, repository.ErrVersionConflict
	}

	updated, err := s.getWorkflowByID(ctx, exec, transition.WorkflowID)
	if err != nil {
		return repository.Workflow{}, err
	}

	return updated, nil
}

func (s *Store) upsertTask(ctx context.Context, exec sqlExecutor, task repository.WorkflowTask) error {
	if task.WorkflowID == "" {
		return errors.New("mysql store: empty workflow id")
	}
	if task.TaskID == "" {
		return errors.New("mysql store: empty task id")
	}
	if task.Status == "" {
		task.Status = types.TaskPending
	}
	if task.Version == 0 {
		task.Version = 1
	}
	if task.CreatedAt.IsZero() {
		task.CreatedAt = s.now()
	}
	if task.UpdatedAt.IsZero() {
		task.UpdatedAt = task.CreatedAt
	}

	// 使用 ON DUPLICATE KEY UPDATE + version = version + 1。
	// 这样可以在高并发场景下保证同一任务快照只保留最新状态，同时版本单调递增用于后续冲突检测。
	_, err := exec.ExecContext(
		ctx,
		queryUpsertTask,
		task.WorkflowID,
		task.TaskID,
		string(task.Status),
		task.CurrentStep,
		task.Output,
		task.Error,
		task.Version,
		task.StartedAt,
		task.FinishedAt,
		task.NextRunAt,
		task.NextAttemptNumber,
		string(task.RetryFailureKind),
		int64(task.RetryDelay),
		task.CreatedAt,
		task.UpdatedAt,
	)
	if err != nil {
		return fmt.Errorf("mysql store: upsert task %q/%q: %w", task.WorkflowID, task.TaskID, err)
	}

	return nil
}

func (s *Store) saveWorkflowDefinition(ctx context.Context, exec sqlExecutor, definition repository.WorkflowDefinition) error {
	if definition.WorkflowID == "" || len(definition.Tasks) == 0 {
		return errors.New("mysql store: workflow definition identity and tasks are required")
	}
	if definition.CreatedAt.IsZero() {
		definition.CreatedAt = s.now()
	}
	if _, err := exec.ExecContext(ctx, queryCreateWorkflowDefinition,
		definition.WorkflowID,
		definition.DefinitionHash,
		definition.SourceYAML,
		definition.CreatedAt,
	); err != nil {
		return fmt.Errorf("mysql store: create workflow definition %q: %w", definition.WorkflowID, err)
	}
	for _, task := range definition.Tasks {
		if task.WorkflowID != definition.WorkflowID || task.TaskID == "" || task.Script == "" {
			return errors.New("mysql store: invalid workflow task definition")
		}
		var timeoutNS any
		if task.Timeout != nil {
			timeoutNS = int64(*task.Timeout)
		}
		retryValues, err := retryPolicyColumns(task.Retry)
		if err != nil {
			return err
		}
		envJSON, err := taskEnvJSON(task.Env)
		if err != nil {
			return fmt.Errorf("mysql store: encode env for %q: %w", task.TaskID, err)
		}
		if _, err := exec.ExecContext(ctx, queryCreateWorkflowTaskDefinition,
			task.WorkflowID,
			task.TaskID,
			task.Script,
			string(task.Executor),
			task.Image,
			task.WorkingDir,
			envJSON,
			timeoutNS,
			retryValues.maxAttempts,
			retryValues.initialBackoff,
			retryValues.maxBackoff,
			retryValues.multiplier,
			retryValues.jitter,
			retryValues.retryOn,
			retryValues.exitCodes,
		); err != nil {
			return fmt.Errorf("mysql store: create workflow task definition %q/%q: %w", task.WorkflowID, task.TaskID, err)
		}
		for _, dependency := range task.DependsOn {
			if _, err := exec.ExecContext(ctx, queryCreateWorkflowTaskDependency,
				task.WorkflowID,
				task.TaskID,
				dependency,
			); err != nil {
				return fmt.Errorf("mysql store: create task dependency %q/%q: %w", task.WorkflowID, task.TaskID, err)
			}
		}
	}
	return nil
}

func (s *Store) createTaskAttempt(ctx context.Context, exec sqlExecutor, attempt repository.TaskAttempt) error {
	if attempt.AttemptID == "" || attempt.WorkflowID == "" || attempt.TaskID == "" || attempt.EngineInstanceID == "" {
		return errors.New("mysql store: task attempt identity is required")
	}
	if attempt.AttemptNumber == 0 {
		return errors.New("mysql store: task attempt number is required")
	}
	if attempt.Status == "" {
		attempt.Status = types.TaskAttemptLaunchPending
	}
	if attempt.Status != types.TaskAttemptLaunchPending {
		return errors.New("mysql store: new task attempt must be LAUNCH_PENDING")
	}
	if attempt.Version == 0 {
		attempt.Version = 1
	}
	if attempt.CreatedAt.IsZero() {
		attempt.CreatedAt = s.now()
	}
	if attempt.UpdatedAt.IsZero() {
		attempt.UpdatedAt = attempt.CreatedAt
	}
	if attempt.LogReference == "" {
		attempt.LogReference = "attempt:" + attempt.AttemptID
	}
	_, err := exec.ExecContext(ctx, queryCreateTaskAttempt,
		attempt.AttemptID,
		attempt.WorkflowID,
		attempt.TaskID,
		attempt.AttemptNumber,
		string(attempt.Status),
		string(attempt.FailureKind),
		attempt.ErrorSummary,
		attempt.Output,
		attempt.ExitCode,
		attempt.ExitSignal,
		attempt.EngineInstanceID,
		attempt.LogReference,
		attempt.Version,
		attempt.CreatedAt,
		attempt.StartedAt,
		attempt.FinishedAt,
		attempt.RecoveredAt,
		attempt.RecoveryReason,
		attempt.UpdatedAt,
	)
	if err != nil {
		var mysqlErr *mysqlDriver.MySQLError
		if errors.As(err, &mysqlErr) && mysqlErr.Number == 1062 {
			return repository.ErrActiveTaskAttempt
		}
		return fmt.Errorf("mysql store: create task attempt %q: %w", attempt.AttemptID, err)
	}
	return nil
}

func (s *Store) transitionTaskAttempt(ctx context.Context, exec sqlExecutor, transition repository.TaskAttemptTransition) (repository.TaskAttempt, error) {
	if transition.AttemptID == "" || transition.ToStatus == "" {
		return repository.TaskAttempt{}, errors.New("mysql store: task attempt transition identity is required")
	}
	if transition.UpdatedAt.IsZero() {
		transition.UpdatedAt = s.now()
	}
	current, err := s.getTaskAttemptByID(ctx, exec, transition.AttemptID)
	if err != nil {
		return repository.TaskAttempt{}, err
	}
	if current.Version != transition.ExpectedVersion {
		return repository.TaskAttempt{}, repository.ErrVersionConflict
	}
	if transition.ExpectedEngineInstanceID != "" && current.EngineInstanceID != transition.ExpectedEngineInstanceID {
		return repository.TaskAttempt{}, repository.ErrTaskAttemptOwnerMismatch
	}
	if err := repository.ValidateTaskAttemptStatusTransition(current.Status, transition.ToStatus); err != nil {
		return repository.TaskAttempt{}, err
	}
	result, err := exec.ExecContext(ctx, queryTransitionTaskAttempt,
		string(transition.ToStatus),
		string(transition.FailureKind),
		transition.ErrorSummary,
		transition.Output,
		transition.ExitCode,
		transition.ExitSignal,
		transition.StartedAt,
		transition.StartedAt,
		transition.FinishedAt,
		transition.FinishedAt,
		transition.RecoveredAt,
		transition.RecoveredAt,
		transition.RecoveryReason,
		transition.UpdatedAt,
		transition.AttemptID,
		transition.ExpectedVersion,
	)
	if err != nil {
		return repository.TaskAttempt{}, fmt.Errorf("mysql store: transition task attempt %q: %w", transition.AttemptID, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return repository.TaskAttempt{}, fmt.Errorf("mysql store: task attempt rows affected: %w", err)
	}
	if affected == 0 {
		return repository.TaskAttempt{}, repository.ErrVersionConflict
	}
	return s.getTaskAttemptByID(ctx, exec, transition.AttemptID)
}

func (s *Store) transitionTaskStatus(ctx context.Context, exec sqlExecutor, transition repository.TaskStatusTransition) (repository.WorkflowTask, error) {
	if transition.WorkflowID == "" {
		return repository.WorkflowTask{}, errors.New("mysql store: empty workflow id")
	}
	if transition.TaskID == "" {
		return repository.WorkflowTask{}, errors.New("mysql store: empty task id")
	}
	if transition.ToStatus == "" {
		return repository.WorkflowTask{}, errors.New("mysql store: empty target task status")
	}
	if transition.UpdatedAt.IsZero() {
		transition.UpdatedAt = s.now()
	}

	current, err := s.getTaskByID(ctx, exec, transition.WorkflowID, transition.TaskID)
	if err != nil {
		return repository.WorkflowTask{}, err
	}
	if current.Version != transition.ExpectedVersion {
		return repository.WorkflowTask{}, repository.ErrVersionConflict
	}
	if err := repository.ValidateTaskStatusTransition(current.Status, transition.ToStatus); err != nil {
		return repository.WorkflowTask{}, err
	}
	if err := repository.ValidateTaskRetryFields(transition.ToStatus, transition.NextRunAt, transition.NextAttemptNumber, transition.RetryFailureKind, transition.RetryDelay); err != nil {
		return repository.WorkflowTask{}, err
	}

	result, err := exec.ExecContext(
		ctx,
		queryTransitionTaskStatus,
		string(transition.ToStatus),
		transition.CurrentStep,
		transition.Output,
		transition.Error,
		transition.StartedAt,
		transition.StartedAt,
		transition.FinishedAt,
		transition.FinishedAt,
		transition.NextRunAt,
		transition.NextAttemptNumber,
		string(transition.RetryFailureKind),
		int64(transition.RetryDelay),
		transition.UpdatedAt,
		transition.WorkflowID,
		transition.TaskID,
		transition.ExpectedVersion,
	)
	if err != nil {
		return repository.WorkflowTask{}, fmt.Errorf("mysql store: transition task %q/%q: %w", transition.WorkflowID, transition.TaskID, err)
	}

	affected, err := result.RowsAffected()
	if err != nil {
		return repository.WorkflowTask{}, fmt.Errorf("mysql store: transition task rows affected: %w", err)
	}
	if affected == 0 {
		exists, existsErr := s.taskExists(ctx, exec, transition.WorkflowID, transition.TaskID)
		if existsErr != nil {
			return repository.WorkflowTask{}, existsErr
		}
		if !exists {
			return repository.WorkflowTask{}, repository.ErrTaskNotFound
		}
		return repository.WorkflowTask{}, repository.ErrVersionConflict
	}

	updated, err := s.getTaskByID(ctx, exec, transition.WorkflowID, transition.TaskID)
	if err != nil {
		return repository.WorkflowTask{}, err
	}

	return updated, nil
}

func (s *Store) appendTaskLog(ctx context.Context, exec sqlExecutor, log repository.TaskLog) error {
	if log.WorkflowID == "" {
		return errors.New("mysql store: empty workflow id")
	}
	if log.TaskID == "" {
		return errors.New("mysql store: empty task id")
	}
	if log.OccurredAt.IsZero() {
		log.OccurredAt = s.now()
	}
	if log.CreatedAt.IsZero() {
		log.CreatedAt = log.OccurredAt
	}

	_, err := exec.ExecContext(
		ctx,
		queryCreateTaskLog,
		log.WorkflowID,
		log.TaskID,
		nullIfEmpty(log.AttemptID),
		log.Kind,
		log.Content,
		log.ToolCall,
		log.OccurredAt,
		log.CreatedAt,
	)
	if err != nil {
		return fmt.Errorf("mysql store: append task log for workflow %q task %q: %w", log.WorkflowID, log.TaskID, err)
	}

	return nil
}

func (s *Store) getWorkflowDefinition(ctx context.Context, exec sqlExecutor, workflowID string) (repository.WorkflowDefinition, error) {
	if workflowID == "" {
		return repository.WorkflowDefinition{}, errors.New("mysql store: empty workflow id")
	}
	definition := repository.WorkflowDefinition{}
	row := exec.QueryRowContext(ctx, querySelectWorkflowDefinition, workflowID)
	if err := row.Scan(&definition.WorkflowID, &definition.DefinitionHash, &definition.SourceYAML, &definition.CreatedAt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return repository.WorkflowDefinition{}, repository.ErrWorkflowDefinitionNotFound
		}
		return repository.WorkflowDefinition{}, fmt.Errorf("mysql store: get workflow definition %q: %w", workflowID, err)
	}

	rows, err := exec.QueryContext(ctx, querySelectWorkflowTaskDefinitions, workflowID)
	if err != nil {
		return repository.WorkflowDefinition{}, fmt.Errorf("mysql store: get workflow task definitions %q: %w", workflowID, err)
	}
	defer rows.Close()
	byID := make(map[string]*repository.WorkflowTaskDefinition)
	for rows.Next() {
		var (
			task             repository.WorkflowTaskDefinition
			envJSON          sql.NullString
			timeoutNS        sql.NullInt64
			maxAttempts      sql.NullInt64
			initialBackoffNS sql.NullInt64
			maxBackoffNS     sql.NullInt64
			multiplier       sql.NullFloat64
			jitter           sql.NullFloat64
			retryOnJSON      sql.NullString
			exitCodesJSON    sql.NullString
		)
		if err := rows.Scan(
			&task.WorkflowID, &task.TaskID, &task.Script, &task.Executor, &task.Image, &task.WorkingDir, &envJSON, &timeoutNS,
			&maxAttempts, &initialBackoffNS, &maxBackoffNS, &multiplier, &jitter,
			&retryOnJSON, &exitCodesJSON,
		); err != nil {
			return repository.WorkflowDefinition{}, fmt.Errorf("mysql store: scan workflow task definition: %w", err)
		}
		if envJSON.Valid && envJSON.String != "" {
			if err := json.Unmarshal([]byte(envJSON.String), &task.Env); err != nil {
				return repository.WorkflowDefinition{}, fmt.Errorf("mysql store: decode env for %q: %w", task.TaskID, err)
			}
			if len(task.Env) == 0 {
				task.Env = nil
			}
		}
		if timeoutNS.Valid {
			timeout := time.Duration(timeoutNS.Int64)
			task.Timeout = &timeout
		}
		if maxAttempts.Valid {
			policy := &types.RetryPolicy{
				MaxAttempts:    uint32(maxAttempts.Int64),
				InitialBackoff: time.Duration(initialBackoffNS.Int64),
				MaxBackoff:     time.Duration(maxBackoffNS.Int64),
				Multiplier:     multiplier.Float64,
				Jitter:         jitter.Float64,
			}
			if retryOnJSON.Valid && retryOnJSON.String != "" {
				if err := json.Unmarshal([]byte(retryOnJSON.String), &policy.RetryOn); err != nil {
					return repository.WorkflowDefinition{}, fmt.Errorf("mysql store: decode retry_on for %q: %w", task.TaskID, err)
				}
			}
			if exitCodesJSON.Valid && exitCodesJSON.String != "" {
				if err := json.Unmarshal([]byte(exitCodesJSON.String), &policy.RetryExitCodes); err != nil {
					return repository.WorkflowDefinition{}, fmt.Errorf("mysql store: decode retry_exit_codes for %q: %w", task.TaskID, err)
				}
			}
			task.Retry = policy
		}
		definition.Tasks = append(definition.Tasks, task)
		byID[task.TaskID] = &definition.Tasks[len(definition.Tasks)-1]
	}
	if err := rows.Err(); err != nil {
		return repository.WorkflowDefinition{}, fmt.Errorf("mysql store: iterate workflow task definitions: %w", err)
	}
	if len(definition.Tasks) == 0 {
		return repository.WorkflowDefinition{}, errors.New("mysql store: workflow definition has no tasks")
	}

	depRows, err := exec.QueryContext(ctx, querySelectWorkflowTaskDependencies, workflowID)
	if err != nil {
		return repository.WorkflowDefinition{}, fmt.Errorf("mysql store: get workflow dependencies %q: %w", workflowID, err)
	}
	defer depRows.Close()
	for depRows.Next() {
		var taskID, dependency string
		if err := depRows.Scan(&taskID, &dependency); err != nil {
			return repository.WorkflowDefinition{}, fmt.Errorf("mysql store: scan workflow dependency: %w", err)
		}
		task, ok := byID[taskID]
		if !ok {
			return repository.WorkflowDefinition{}, fmt.Errorf("mysql store: dependency references missing task %q", taskID)
		}
		task.DependsOn = append(task.DependsOn, dependency)
	}
	if err := depRows.Err(); err != nil {
		return repository.WorkflowDefinition{}, fmt.Errorf("mysql store: iterate workflow dependencies: %w", err)
	}
	return definition, nil
}

func (s *Store) getTaskAttemptByID(ctx context.Context, exec sqlExecutor, attemptID string) (repository.TaskAttempt, error) {
	if attemptID == "" {
		return repository.TaskAttempt{}, errors.New("mysql store: empty task attempt id")
	}
	attempt, err := scanTaskAttemptRow(exec.QueryRowContext(ctx, querySelectTaskAttemptByID, attemptID).Scan)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return repository.TaskAttempt{}, repository.ErrTaskAttemptNotFound
		}
		return repository.TaskAttempt{}, fmt.Errorf("mysql store: get task attempt %q: %w", attemptID, err)
	}
	return attempt, nil
}

func (s *Store) listTaskAttempts(ctx context.Context, exec sqlExecutor, workflowID, taskID string) ([]repository.TaskAttempt, error) {
	if workflowID == "" || taskID == "" {
		return nil, errors.New("mysql store: workflow id and task id are required")
	}
	rows, err := exec.QueryContext(ctx, queryListTaskAttempts, workflowID, taskID)
	if err != nil {
		return nil, fmt.Errorf("mysql store: list task attempts %q/%q: %w", workflowID, taskID, err)
	}
	defer rows.Close()
	return scanTaskAttempts(rows)
}

func (s *Store) listActiveTaskAttempts(ctx context.Context, exec sqlExecutor, workflowID string) ([]repository.TaskAttempt, error) {
	if workflowID == "" {
		return nil, errors.New("mysql store: empty workflow id")
	}
	rows, err := exec.QueryContext(ctx, queryListActiveTaskAttempts, workflowID)
	if err != nil {
		return nil, fmt.Errorf("mysql store: list active task attempts %q: %w", workflowID, err)
	}
	defer rows.Close()
	return scanTaskAttempts(rows)
}

func (s *Store) getWorkflowByID(ctx context.Context, exec sqlExecutor, workflowID string) (repository.Workflow, error) {
	if workflowID == "" {
		return repository.Workflow{}, errors.New("mysql store: empty workflow id")
	}

	row := exec.QueryRowContext(ctx, querySelectWorkflowByID, workflowID)
	workflow, err := scanWorkflowRow(row.Scan)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return repository.Workflow{}, repository.ErrWorkflowNotFound
		}
		return repository.Workflow{}, fmt.Errorf("mysql store: get workflow %q: %w", workflowID, err)
	}

	return workflow, nil
}

func (s *Store) getTaskByID(ctx context.Context, exec sqlExecutor, workflowID, taskID string) (repository.WorkflowTask, error) {
	if workflowID == "" {
		return repository.WorkflowTask{}, errors.New("mysql store: empty workflow id")
	}
	if taskID == "" {
		return repository.WorkflowTask{}, errors.New("mysql store: empty task id")
	}

	row := exec.QueryRowContext(ctx, querySelectTaskByID, workflowID, taskID)
	task, err := scanWorkflowTaskRow(row.Scan)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return repository.WorkflowTask{}, repository.ErrTaskNotFound
		}
		return repository.WorkflowTask{}, fmt.Errorf("mysql store: get task %q/%q: %w", workflowID, taskID, err)
	}

	return task, nil
}

func (s *Store) getWorkflowTasksByWorkflowID(ctx context.Context, exec sqlExecutor, workflowID string) ([]repository.WorkflowTask, error) {
	if workflowID == "" {
		return nil, errors.New("mysql store: empty workflow id")
	}

	rows, err := exec.QueryContext(ctx, querySelectWorkflowTasks, workflowID)
	if err != nil {
		return nil, fmt.Errorf("mysql store: get workflow tasks for %q: %w", workflowID, err)
	}
	defer rows.Close()

	tasks := make([]repository.WorkflowTask, 0, 16)
	for rows.Next() {
		task, err := scanWorkflowTaskRow(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("mysql store: scan workflow task: %w", err)
		}
		tasks = append(tasks, task)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("mysql store: iterate workflow tasks: %w", err)
	}

	return tasks, nil
}

func (s *Store) workflowExists(ctx context.Context, exec sqlExecutor, workflowID string) (bool, error) {
	row := exec.QueryRowContext(ctx, queryWorkflowExists, workflowID)
	var marker int
	err := row.Scan(&marker)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return false, fmt.Errorf("mysql store: check workflow existence %q: %w", workflowID, err)
}

func (s *Store) taskExists(ctx context.Context, exec sqlExecutor, workflowID, taskID string) (bool, error) {
	row := exec.QueryRowContext(ctx, queryTaskExists, workflowID, taskID)
	var marker int
	err := row.Scan(&marker)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return false, fmt.Errorf("mysql store: check task existence %q/%q: %w", workflowID, taskID, err)
}

func (s *Store) ensureOpen() error {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.closed {
		return errStoreClosed
	}
	return nil
}

type scanFunc func(dest ...any) error

func scanWorkflowRow(scan scanFunc) (repository.Workflow, error) {
	var (
		workflow   repository.Workflow
		status     string
		errText    sql.NullString
		startedAt  sql.NullTime
		finishedAt sql.NullTime
		deadlineAt sql.NullTime
	)

	err := scan(
		&workflow.WorkflowID,
		&status,
		&errText,
		&workflow.Version,
		&workflow.SubmittedAt,
		&startedAt,
		&finishedAt,
		&deadlineAt,
		&workflow.CreatedAt,
		&workflow.UpdatedAt,
	)
	if err != nil {
		return repository.Workflow{}, err
	}

	workflow.Status = types.WorkflowStatus(status)
	if errText.Valid {
		workflow.Error = errText.String
	}
	if startedAt.Valid {
		ts := startedAt.Time
		workflow.StartedAt = &ts
	}
	if finishedAt.Valid {
		ts := finishedAt.Time
		workflow.FinishedAt = &ts
	}
	if deadlineAt.Valid {
		ts := deadlineAt.Time
		workflow.DeadlineAt = &ts
	}

	return workflow, nil
}

func scanWorkflowTaskRow(scan scanFunc) (repository.WorkflowTask, error) {
	var (
		task              repository.WorkflowTask
		status            string
		output            sql.NullString
		errText           sql.NullString
		startedAt         sql.NullTime
		finishedAt        sql.NullTime
		nextRunAt         sql.NullTime
		nextAttemptNumber sql.NullInt64
		retryFailureKind  sql.NullString
		retryDelayNS      sql.NullInt64
	)

	err := scan(
		&task.WorkflowID,
		&task.TaskID,
		&status,
		&task.CurrentStep,
		&output,
		&errText,
		&task.Version,
		&startedAt,
		&finishedAt,
		&nextRunAt,
		&nextAttemptNumber,
		&retryFailureKind,
		&retryDelayNS,
		&task.CreatedAt,
		&task.UpdatedAt,
	)
	if err != nil {
		return repository.WorkflowTask{}, err
	}

	task.Status = types.TaskStatus(status)
	if output.Valid {
		task.Output = output.String
	}
	if errText.Valid {
		task.Error = errText.String
	}
	if startedAt.Valid {
		ts := startedAt.Time
		task.StartedAt = &ts
	}
	if finishedAt.Valid {
		ts := finishedAt.Time
		task.FinishedAt = &ts
	}
	if nextRunAt.Valid {
		ts := nextRunAt.Time
		task.NextRunAt = &ts
	}
	if nextAttemptNumber.Valid {
		task.NextAttemptNumber = uint32(nextAttemptNumber.Int64)
	}
	if retryFailureKind.Valid {
		task.RetryFailureKind = types.TaskFailureKind(retryFailureKind.String)
	}
	if retryDelayNS.Valid {
		task.RetryDelay = time.Duration(retryDelayNS.Int64)
	}

	return task, nil
}

func scanTaskAttemptRow(scan scanFunc) (repository.TaskAttempt, error) {
	var (
		attempt        repository.TaskAttempt
		status         string
		failureKind    string
		errorSummary   sql.NullString
		output         sql.NullString
		exitCode       sql.NullInt64
		exitSignal     sql.NullString
		startedAt      sql.NullTime
		finishedAt     sql.NullTime
		recoveredAt    sql.NullTime
		recoveryReason sql.NullString
	)
	if err := scan(
		&attempt.AttemptID,
		&attempt.WorkflowID,
		&attempt.TaskID,
		&attempt.AttemptNumber,
		&status,
		&failureKind,
		&errorSummary,
		&output,
		&exitCode,
		&exitSignal,
		&attempt.EngineInstanceID,
		&attempt.LogReference,
		&attempt.Version,
		&attempt.CreatedAt,
		&startedAt,
		&finishedAt,
		&recoveredAt,
		&recoveryReason,
		&attempt.UpdatedAt,
	); err != nil {
		return repository.TaskAttempt{}, err
	}
	attempt.Status = types.TaskAttemptStatus(status)
	attempt.FailureKind = types.TaskFailureKind(failureKind)
	if errorSummary.Valid {
		attempt.ErrorSummary = errorSummary.String
	}
	if output.Valid {
		attempt.Output = output.String
	}
	if exitCode.Valid {
		code := int(exitCode.Int64)
		attempt.ExitCode = &code
	}
	if exitSignal.Valid {
		attempt.ExitSignal = exitSignal.String
	}
	if startedAt.Valid {
		ts := startedAt.Time
		attempt.StartedAt = &ts
	}
	if finishedAt.Valid {
		ts := finishedAt.Time
		attempt.FinishedAt = &ts
	}
	if recoveredAt.Valid {
		ts := recoveredAt.Time
		attempt.RecoveredAt = &ts
	}
	if recoveryReason.Valid {
		attempt.RecoveryReason = recoveryReason.String
	}
	return attempt, nil
}

func scanTaskAttempts(rows *sql.Rows) ([]repository.TaskAttempt, error) {
	attempts := make([]repository.TaskAttempt, 0)
	for rows.Next() {
		attempt, err := scanTaskAttemptRow(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("mysql store: scan task attempt: %w", err)
		}
		attempts = append(attempts, attempt)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("mysql store: iterate task attempts: %w", err)
	}
	return attempts, nil
}

func nullIfEmpty(value string) any {
	if value == "" {
		return nil
	}
	return value
}

type retryColumns struct {
	maxAttempts    any
	initialBackoff any
	maxBackoff     any
	multiplier     any
	jitter         any
	retryOn        any
	exitCodes      any
}

func taskEnvJSON(env map[string]string) (any, error) {
	if len(env) == 0 {
		return nil, nil
	}
	encoded, err := json.Marshal(env)
	if err != nil {
		return nil, err
	}
	return string(encoded), nil
}

func retryPolicyColumns(policy *types.RetryPolicy) (retryColumns, error) {
	if policy == nil {
		return retryColumns{}, nil
	}
	retryOn, err := json.Marshal(policy.RetryOn)
	if err != nil {
		return retryColumns{}, fmt.Errorf("mysql store: encode retry_on: %w", err)
	}
	exitCodes, err := json.Marshal(policy.RetryExitCodes)
	if err != nil {
		return retryColumns{}, fmt.Errorf("mysql store: encode retry_exit_codes: %w", err)
	}
	return retryColumns{
		maxAttempts:    policy.MaxAttempts,
		initialBackoff: int64(policy.InitialBackoff),
		maxBackoff:     int64(policy.MaxBackoff),
		multiplier:     policy.Multiplier,
		jitter:         policy.Jitter,
		retryOn:        string(retryOn),
		exitCodes:      string(exitCodes),
	}, nil
}
