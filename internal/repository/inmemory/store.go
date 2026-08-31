package inmemory

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/nexus-ops/nexus-ops/internal/repository"
	"github.com/nexus-ops/nexus-ops/pkg/types"
)

// defaultTaskLogLimit 限制单次读取日志数量，避免无上限查询影响内存占用。
const defaultTaskLogLimit = 500

// defaultWorkflowListLimit 限制默认返回的工作流数量，避免一次性返回过多记录。
const defaultWorkflowListLimit = 100

// errStoreClosed 表示仓储已关闭，后续读写都应快速失败。
var errStoreClosed = errors.New("inmemory store: store already closed")

// Store 是 repository.Store 的内存实现，主要用于测试与本地开发。
type Store struct {
	mu sync.RWMutex
	// closed 表示 Store.Close 已被调用；关闭后所有后续读写都应失败。
	closed bool

	workflows   map[string]repository.Workflow
	tasks       map[string]map[string]repository.WorkflowTask
	definitions map[string]repository.WorkflowDefinition
	attempts    map[string]repository.TaskAttempt
	attemptIDs  map[string]map[string][]string
	logs        map[string][]repository.TaskLog
	nextLogID   uint64
	// revision 记录内存仓储的写入修订号。
	// 任意成功写操作都会递增；RunInTx 提交快照前会比对该值，
	// 若已变化则返回版本冲突，避免旧快照覆盖并发写入。
	revision uint64
	now      func() time.Time
}

// txStore 是一次事务执行期间使用的快照副本。
type txStore struct {
	workflows   map[string]repository.Workflow
	tasks       map[string]map[string]repository.WorkflowTask
	definitions map[string]repository.WorkflowDefinition
	attempts    map[string]repository.TaskAttempt
	attemptIDs  map[string]map[string][]string
	logs        map[string][]repository.TaskLog
	nextLogID   uint64
	// baseRevision 是事务快照创建时的仓储修订号。
	// 提交时若 Store.revision 与其不一致，说明事务期间发生了并发写入。
	baseRevision uint64
	now          func() time.Time
}

var _ repository.Store = (*Store)(nil)

// New 创建空的内存仓储，统一使用 UTC 时间便于测试和比较。
func New() *Store {
	return &Store{
		workflows:   make(map[string]repository.Workflow),
		tasks:       make(map[string]map[string]repository.WorkflowTask),
		definitions: make(map[string]repository.WorkflowDefinition),
		attempts:    make(map[string]repository.TaskAttempt),
		attemptIDs:  make(map[string]map[string][]string),
		logs:        make(map[string][]repository.TaskLog),
		now: func() time.Time {
			return time.Now().UTC()
		},
	}
}

func (s *Store) Ping(ctx context.Context) error {
	if err := s.ensureOpen(); err != nil {
		return err
	}
	return ctx.Err()
}

func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	return nil
}

func (s *Store) RunInTx(ctx context.Context, fn func(ctx context.Context, tx repository.TxStore) error) error {
	if err := s.ensureOpen(); err != nil {
		return err
	}
	if fn == nil {
		return errors.New("inmemory store: nil transaction function")
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	// 在读锁下复制快照；事务回调只修改副本，避免长时间持有写锁。
	s.mu.RLock()
	tx := &txStore{
		workflows:    cloneWorkflows(s.workflows),
		tasks:        cloneTasks(s.tasks),
		definitions:  cloneDefinitions(s.definitions),
		attempts:     cloneAttempts(s.attempts),
		attemptIDs:   cloneAttemptIDs(s.attemptIDs),
		logs:         cloneLogs(s.logs),
		nextLogID:    s.nextLogID,
		baseRevision: s.revision,
		now:          s.now,
	}
	s.mu.RUnlock()

	if err := fn(ctx, tx); err != nil {
		return err
	}

	// 回调成功后一次性提交，保证外部视角下的原子性。
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errStoreClosed
	}
	// 事务回调是在快照上执行的，这里在提交前做一次并发冲突检测：
	// 若事务期间有其他写入推进了 revision，则拒绝提交旧快照。
	if s.revision != tx.baseRevision {
		return repository.ErrVersionConflict
	}
	s.workflows = tx.workflows
	s.tasks = tx.tasks
	s.definitions = tx.definitions
	s.attempts = tx.attempts
	s.attemptIDs = tx.attemptIDs
	s.logs = tx.logs
	s.nextLogID = tx.nextLogID
	s.bumpRevisionLocked()
	return nil
}

func (s *Store) SaveWorkflow(ctx context.Context, workflow repository.Workflow) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errStoreClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := saveWorkflow(s.workflows, workflow, s.now); err != nil {
		return err
	}
	s.bumpRevisionLocked()
	return nil
}

func (s *Store) CreateWorkflow(ctx context.Context, workflow repository.Workflow) error {
	return s.SaveWorkflow(ctx, workflow)
}

func (s *Store) TransitionWorkflowStatus(ctx context.Context, transition repository.WorkflowStatusTransition) (repository.Workflow, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return repository.Workflow{}, errStoreClosed
	}
	if err := ctx.Err(); err != nil {
		return repository.Workflow{}, err
	}
	updated, err := transitionWorkflowStatus(s.workflows, transition, s.now)
	if err != nil {
		return repository.Workflow{}, err
	}
	s.bumpRevisionLocked()
	return cloneWorkflow(updated), nil
}

func (s *Store) UpsertTask(ctx context.Context, task repository.WorkflowTask) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errStoreClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := upsertTask(s.workflows, s.tasks, task, s.now); err != nil {
		return err
	}
	s.bumpRevisionLocked()
	return nil
}

func (s *Store) SaveWorkflowDefinition(ctx context.Context, definition repository.WorkflowDefinition) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errStoreClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := saveWorkflowDefinition(s.workflows, s.definitions, definition, s.now); err != nil {
		return err
	}
	s.bumpRevisionLocked()
	return nil
}

func (s *Store) TransitionTaskStatus(ctx context.Context, transition repository.TaskStatusTransition) (repository.WorkflowTask, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return repository.WorkflowTask{}, errStoreClosed
	}
	if err := ctx.Err(); err != nil {
		return repository.WorkflowTask{}, err
	}
	updated, err := transitionTaskStatus(s.tasks, transition, s.now)
	if err != nil {
		return repository.WorkflowTask{}, err
	}
	s.bumpRevisionLocked()
	return cloneTask(updated), nil
}

func (s *Store) CreateTaskAttempt(ctx context.Context, attempt repository.TaskAttempt) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errStoreClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := createTaskAttempt(s.workflows, s.tasks, s.attempts, s.attemptIDs, attempt, s.now); err != nil {
		return err
	}
	s.bumpRevisionLocked()
	return nil
}

func (s *Store) TransitionTaskAttempt(ctx context.Context, transition repository.TaskAttemptTransition) (repository.TaskAttempt, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return repository.TaskAttempt{}, errStoreClosed
	}
	if err := ctx.Err(); err != nil {
		return repository.TaskAttempt{}, err
	}
	updated, err := transitionTaskAttempt(s.attempts, transition, s.now)
	if err != nil {
		return repository.TaskAttempt{}, err
	}
	s.bumpRevisionLocked()
	return cloneAttempt(updated), nil
}

func (s *Store) AppendTaskLog(ctx context.Context, log repository.TaskLog) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errStoreClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := appendTaskLog(s.workflows, s.tasks, s.attempts, s.logs, &s.nextLogID, log, s.now); err != nil {
		return err
	}
	s.bumpRevisionLocked()
	return nil
}

func (s *Store) GetWorkflow(ctx context.Context, workflowID string) (repository.Workflow, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return repository.Workflow{}, errStoreClosed
	}
	if err := ctx.Err(); err != nil {
		return repository.Workflow{}, err
	}
	workflow, ok := s.workflows[workflowID]
	if !ok {
		return repository.Workflow{}, repository.ErrWorkflowNotFound
	}
	return cloneWorkflow(workflow), nil
}

func (s *Store) GetWorkflowTasks(ctx context.Context, workflowID string) ([]repository.WorkflowTask, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, errStoreClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, ok := s.workflows[workflowID]; !ok {
		return nil, repository.ErrWorkflowNotFound
	}

	taskMap := s.tasks[workflowID]
	tasks := make([]repository.WorkflowTask, 0, len(taskMap))
	for _, task := range taskMap {
		tasks = append(tasks, cloneTask(task))
	}
	// 保证返回顺序稳定，减少调用方对 map 遍历随机性的处理成本。
	sort.Slice(tasks, func(i, j int) bool { return tasks[i].TaskID < tasks[j].TaskID })
	return tasks, nil
}

func (s *Store) GetWorkflowDefinition(ctx context.Context, workflowID string) (repository.WorkflowDefinition, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return repository.WorkflowDefinition{}, errStoreClosed
	}
	if err := ctx.Err(); err != nil {
		return repository.WorkflowDefinition{}, err
	}
	definition, ok := s.definitions[workflowID]
	if !ok {
		return repository.WorkflowDefinition{}, repository.ErrWorkflowDefinitionNotFound
	}
	return cloneDefinition(definition), nil
}

func (s *Store) GetWorkflowSnapshot(ctx context.Context, workflowID string) (repository.WorkflowSnapshot, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return repository.WorkflowSnapshot{}, errStoreClosed
	}
	if err := ctx.Err(); err != nil {
		return repository.WorkflowSnapshot{}, err
	}

	workflow, ok := s.workflows[workflowID]
	if !ok {
		return repository.WorkflowSnapshot{}, repository.ErrWorkflowNotFound
	}
	taskMap := s.tasks[workflowID]
	tasks := make([]repository.WorkflowTask, 0, len(taskMap))
	for _, task := range taskMap {
		tasks = append(tasks, cloneTask(task))
	}
	sort.Slice(tasks, func(i, j int) bool { return tasks[i].TaskID < tasks[j].TaskID })

	return repository.WorkflowSnapshot{
		Workflow: cloneWorkflow(workflow),
		Tasks:    tasks,
	}, nil
}

func (s *Store) ListWorkflows(ctx context.Context, limit int) ([]repository.Workflow, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, errStoreClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if limit <= 0 {
		limit = defaultWorkflowListLimit
	}

	workflows := make([]repository.Workflow, 0, len(s.workflows))
	for _, workflow := range s.workflows {
		workflows = append(workflows, cloneWorkflow(workflow))
	}

	// 结果按 submitted_at 倒序排列，便于直接查看最近执行的 workflow。
	sort.Slice(workflows, func(i, j int) bool {
		if workflows[i].SubmittedAt.Equal(workflows[j].SubmittedAt) {
			return workflows[i].WorkflowID > workflows[j].WorkflowID
		}
		return workflows[i].SubmittedAt.After(workflows[j].SubmittedAt)
	})

	if len(workflows) > limit {
		workflows = workflows[:limit]
	}

	return workflows, nil
}

func (s *Store) ListRecoverableWorkflows(ctx context.Context) ([]repository.Workflow, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, errStoreClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	workflows := make([]repository.Workflow, 0)
	for _, workflow := range s.workflows {
		if workflow.Status == types.WorkflowPending || workflow.Status == types.WorkflowRunning {
			workflows = append(workflows, cloneWorkflow(workflow))
		}
	}
	sort.Slice(workflows, func(i, j int) bool {
		if workflows[i].SubmittedAt.Equal(workflows[j].SubmittedAt) {
			return workflows[i].WorkflowID < workflows[j].WorkflowID
		}
		return workflows[i].SubmittedAt.Before(workflows[j].SubmittedAt)
	})
	return workflows, nil
}

func (s *Store) GetTaskAttempt(ctx context.Context, attemptID string) (repository.TaskAttempt, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return repository.TaskAttempt{}, errStoreClosed
	}
	if err := ctx.Err(); err != nil {
		return repository.TaskAttempt{}, err
	}
	attempt, ok := s.attempts[attemptID]
	if !ok {
		return repository.TaskAttempt{}, repository.ErrTaskAttemptNotFound
	}
	return cloneAttempt(attempt), nil
}

func (s *Store) ListTaskAttempts(ctx context.Context, workflowID, taskID string) ([]repository.TaskAttempt, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, errStoreClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, ok := s.workflows[workflowID]; !ok {
		return nil, repository.ErrWorkflowNotFound
	}
	ids := s.attemptIDs[workflowID][taskID]
	attempts := make([]repository.TaskAttempt, 0, len(ids))
	for _, id := range ids {
		attempts = append(attempts, cloneAttempt(s.attempts[id]))
	}
	sort.Slice(attempts, func(i, j int) bool { return attempts[i].AttemptNumber < attempts[j].AttemptNumber })
	return attempts, nil
}

func (s *Store) ListActiveTaskAttempts(ctx context.Context, workflowID string) ([]repository.TaskAttempt, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, errStoreClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, ok := s.workflows[workflowID]; !ok {
		return nil, repository.ErrWorkflowNotFound
	}

	attempts := make([]repository.TaskAttempt, 0)
	for _, ids := range s.attemptIDs[workflowID] {
		for _, id := range ids {
			attempt := s.attempts[id]
			if !repository.IsTerminalTaskAttemptStatus(attempt.Status) {
				attempts = append(attempts, cloneAttempt(attempt))
			}
		}
	}
	sort.Slice(attempts, func(i, j int) bool {
		if attempts[i].TaskID == attempts[j].TaskID {
			return attempts[i].AttemptNumber < attempts[j].AttemptNumber
		}
		return attempts[i].TaskID < attempts[j].TaskID
	})
	return attempts, nil
}

func (s *Store) ListTaskLogs(ctx context.Context, workflowID string, limit int) ([]repository.TaskLog, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, errStoreClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, ok := s.workflows[workflowID]; !ok {
		return nil, repository.ErrWorkflowNotFound
	}

	if limit <= 0 {
		limit = defaultTaskLogLimit
	}

	logs := append([]repository.TaskLog(nil), s.logs[workflowID]...)
	sort.SliceStable(logs, func(i, j int) bool {
		if logs[i].OccurredAt.Equal(logs[j].OccurredAt) {
			return logs[i].ID < logs[j].ID
		}
		return logs[i].OccurredAt.Before(logs[j].OccurredAt)
	})
	if len(logs) > limit {
		logs = logs[:limit]
	}
	return logs, nil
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

// QueryTaskAttemptLogs implements repository.Store log pagination for the in-memory store.
func (s *Store) QueryTaskAttemptLogs(ctx context.Context, attemptID string, query repository.TaskLogQuery) (repository.TaskLogPage, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return repository.TaskLogPage{}, errStoreClosed
	}
	if err := ctx.Err(); err != nil {
		return repository.TaskLogPage{}, err
	}
	attempt, ok := s.attempts[attemptID]
	if !ok {
		return repository.TaskLogPage{}, repository.ErrTaskAttemptNotFound
	}
	if query.Limit <= 0 {
		query.Limit = defaultTaskLogLimit
	}
	if query.Direction == "" {
		query.Direction = repository.TaskLogDirectionBackward
	}
	if query.Direction != repository.TaskLogDirectionForward && query.Direction != repository.TaskLogDirectionBackward {
		return repository.TaskLogPage{}, fmt.Errorf("inmemory store: invalid task log direction %q", query.Direction)
	}

	logs := make([]repository.TaskLog, 0)
	for _, log := range s.logs[attempt.WorkflowID] {
		if log.AttemptID == attemptID {
			logs = append(logs, log)
		}
	}
	sort.SliceStable(logs, func(i, j int) bool {
		return taskLogBefore(logs[i], logs[j])
	})

	eligible := make([]repository.TaskLog, 0, len(logs))
	for _, log := range logs {
		if query.Cursor == nil || taskLogIsInDirection(log, *query.Cursor, query.Direction) {
			eligible = append(eligible, log)
		}
	}

	page := repository.TaskLogPage{}
	if query.Direction == repository.TaskLogDirectionForward {
		if len(eligible) > query.Limit {
			page.NextCursor = taskLogCursor(eligible[query.Limit-1])
			eligible = eligible[:query.Limit]
		}
		page.Logs = eligible
		return page, nil
	}

	start := 0
	if len(eligible) > query.Limit {
		start = len(eligible) - query.Limit
		page.NextCursor = taskLogCursor(eligible[start])
	}
	page.Logs = append([]repository.TaskLog(nil), eligible[start:]...)
	return page, nil
}

func taskLogBefore(a, b repository.TaskLog) bool {
	if a.OccurredAt.Equal(b.OccurredAt) {
		return a.ID < b.ID
	}
	return a.OccurredAt.Before(b.OccurredAt)
}

func taskLogIsInDirection(log repository.TaskLog, cursor repository.TaskLogCursor, direction repository.TaskLogDirection) bool {
	if log.OccurredAt.Equal(cursor.OccurredAt) {
		if direction == repository.TaskLogDirectionForward {
			return log.ID > cursor.ID
		}
		return log.ID < cursor.ID
	}
	if direction == repository.TaskLogDirectionForward {
		return log.OccurredAt.After(cursor.OccurredAt)
	}
	return log.OccurredAt.Before(cursor.OccurredAt)
}

func taskLogCursor(log repository.TaskLog) *repository.TaskLogCursor {
	return &repository.TaskLogCursor{OccurredAt: log.OccurredAt, ID: log.ID}
}

func (tx *txStore) SaveWorkflow(ctx context.Context, workflow repository.Workflow) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return saveWorkflow(tx.workflows, workflow, tx.now)
}

func (tx *txStore) CreateWorkflow(ctx context.Context, workflow repository.Workflow) error {
	return tx.SaveWorkflow(ctx, workflow)
}

func (tx *txStore) TransitionWorkflowStatus(ctx context.Context, transition repository.WorkflowStatusTransition) (repository.Workflow, error) {
	if err := ctx.Err(); err != nil {
		return repository.Workflow{}, err
	}
	updated, err := transitionWorkflowStatus(tx.workflows, transition, tx.now)
	if err != nil {
		return repository.Workflow{}, err
	}
	return cloneWorkflow(updated), nil
}

func (tx *txStore) UpsertTask(ctx context.Context, task repository.WorkflowTask) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return upsertTask(tx.workflows, tx.tasks, task, tx.now)
}

func (tx *txStore) SaveWorkflowDefinition(ctx context.Context, definition repository.WorkflowDefinition) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return saveWorkflowDefinition(tx.workflows, tx.definitions, definition, tx.now)
}

func (tx *txStore) TransitionTaskStatus(ctx context.Context, transition repository.TaskStatusTransition) (repository.WorkflowTask, error) {
	if err := ctx.Err(); err != nil {
		return repository.WorkflowTask{}, err
	}
	updated, err := transitionTaskStatus(tx.tasks, transition, tx.now)
	if err != nil {
		return repository.WorkflowTask{}, err
	}
	return cloneTask(updated), nil
}

func (tx *txStore) CreateTaskAttempt(ctx context.Context, attempt repository.TaskAttempt) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return createTaskAttempt(tx.workflows, tx.tasks, tx.attempts, tx.attemptIDs, attempt, tx.now)
}

func (tx *txStore) TransitionTaskAttempt(ctx context.Context, transition repository.TaskAttemptTransition) (repository.TaskAttempt, error) {
	if err := ctx.Err(); err != nil {
		return repository.TaskAttempt{}, err
	}
	updated, err := transitionTaskAttempt(tx.attempts, transition, tx.now)
	if err != nil {
		return repository.TaskAttempt{}, err
	}
	return cloneAttempt(updated), nil
}

func (tx *txStore) AppendTaskLog(ctx context.Context, log repository.TaskLog) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return appendTaskLog(tx.workflows, tx.tasks, tx.attempts, tx.logs, &tx.nextLogID, log, tx.now)
}

func saveWorkflow(workflows map[string]repository.Workflow, workflow repository.Workflow, nowFn func() time.Time) error {
	if workflow.WorkflowID == "" {
		return errors.New("inmemory store: empty workflow id")
	}
	// SaveWorkflow 仅用于创建，不允许覆盖已有工作流。
	if _, exists := workflows[workflow.WorkflowID]; exists {
		return fmt.Errorf("inmemory store: workflow %q already exists", workflow.WorkflowID)
	}
	// 为未设置的字段设置默认缺省值
	if workflow.Status == "" {
		workflow.Status = types.WorkflowPending
	}
	if workflow.Version == 0 {
		workflow.Version = 1
	}
	if workflow.SubmittedAt.IsZero() {
		workflow.SubmittedAt = nowFn()
	}
	if workflow.CreatedAt.IsZero() {
		workflow.CreatedAt = workflow.SubmittedAt
	}
	if workflow.UpdatedAt.IsZero() {
		workflow.UpdatedAt = workflow.CreatedAt
	}
	workflows[workflow.WorkflowID] = cloneWorkflow(workflow)
	return nil
}

func transitionWorkflowStatus(workflows map[string]repository.Workflow, transition repository.WorkflowStatusTransition, nowFn func() time.Time) (repository.Workflow, error) {
	if transition.WorkflowID == "" {
		return repository.Workflow{}, errors.New("inmemory store: empty workflow id")
	}
	if transition.ToStatus == "" {
		return repository.Workflow{}, errors.New("inmemory store: empty target workflow status")
	}
	if transition.UpdatedAt.IsZero() {
		transition.UpdatedAt = nowFn()
	}
	transition.UpdatedAt = transition.UpdatedAt.UTC()

	current, ok := workflows[transition.WorkflowID]
	if !ok {
		return repository.Workflow{}, repository.ErrWorkflowNotFound
	}
	// 通过 ExpectedVersion 做乐观锁，避免并发写覆盖。
	if current.Version != transition.ExpectedVersion {
		return repository.Workflow{}, repository.ErrVersionConflict
	}
	if err := repository.ValidateWorkflowStatusTransition(current.Status, transition.ToStatus); err != nil {
		return repository.Workflow{}, err
	}

	current.Status = transition.ToStatus
	current.Error = transition.Error
	if transition.StartedAt != nil && current.StartedAt == nil {
		ts := transition.StartedAt.UTC()
		current.StartedAt = &ts
	}
	if transition.FinishedAt != nil {
		ts := transition.FinishedAt.UTC()
		current.FinishedAt = &ts
	}
	current.Version++
	current.UpdatedAt = transition.UpdatedAt
	workflows[transition.WorkflowID] = current
	return current, nil
}

func saveWorkflowDefinition(workflows map[string]repository.Workflow, definitions map[string]repository.WorkflowDefinition, definition repository.WorkflowDefinition, nowFn func() time.Time) error {
	if definition.WorkflowID == "" {
		return errors.New("inmemory store: empty workflow definition workflow id")
	}
	if _, ok := workflows[definition.WorkflowID]; !ok {
		return repository.ErrWorkflowNotFound
	}
	if len(definition.Tasks) == 0 {
		return errors.New("inmemory store: workflow definition has no tasks")
	}
	if _, exists := definitions[definition.WorkflowID]; exists {
		return fmt.Errorf("inmemory store: workflow definition %q already exists", definition.WorkflowID)
	}
	if definition.CreatedAt.IsZero() {
		definition.CreatedAt = nowFn()
	}
	seen := make(map[string]struct{}, len(definition.Tasks))
	for _, task := range definition.Tasks {
		if task.WorkflowID != definition.WorkflowID || task.TaskID == "" || task.Script == "" {
			return errors.New("inmemory store: invalid workflow task definition")
		}
		if _, exists := seen[task.TaskID]; exists {
			return fmt.Errorf("inmemory store: duplicate workflow task definition %q", task.TaskID)
		}
		seen[task.TaskID] = struct{}{}
	}
	for _, task := range definition.Tasks {
		for _, dependency := range task.DependsOn {
			if _, ok := seen[dependency]; !ok {
				return fmt.Errorf("inmemory store: task definition %q depends on unknown task %q", task.TaskID, dependency)
			}
		}
	}
	definitions[definition.WorkflowID] = cloneDefinition(definition)
	return nil
}

func upsertTask(workflows map[string]repository.Workflow, tasks map[string]map[string]repository.WorkflowTask, task repository.WorkflowTask, nowFn func() time.Time) error {
	if task.WorkflowID == "" {
		return errors.New("inmemory store: empty workflow id")
	}
	if task.TaskID == "" {
		return errors.New("inmemory store: empty task id")
	}
	if _, ok := workflows[task.WorkflowID]; !ok {
		return repository.ErrWorkflowNotFound
	}
	if task.Status == "" {
		task.Status = types.TaskPending
	}
	if task.Version == 0 {
		task.Version = 1
	}
	if task.CreatedAt.IsZero() {
		task.CreatedAt = nowFn()
	}
	if task.UpdatedAt.IsZero() {
		task.UpdatedAt = task.CreatedAt
	}

	taskMap := tasks[task.WorkflowID]
	if taskMap == nil {
		taskMap = make(map[string]repository.WorkflowTask)
		tasks[task.WorkflowID] = taskMap
	}

	current, exists := taskMap[task.TaskID]
	if !exists {
		taskMap[task.TaskID] = cloneTask(task)
		return nil
	}

	// 更新时只覆盖可变字段，保留既有时间线信息。
	current.Status = task.Status
	current.CurrentStep = task.CurrentStep
	current.Output = task.Output
	current.Error = task.Error
	if current.StartedAt == nil && task.StartedAt != nil {
		ts := task.StartedAt.UTC()
		current.StartedAt = &ts
	}
	if task.FinishedAt != nil {
		ts := task.FinishedAt.UTC()
		current.FinishedAt = &ts
	}
	current.NextRunAt = nil
	if task.NextRunAt != nil {
		ts := task.NextRunAt.UTC()
		current.NextRunAt = &ts
	}
	current.NextAttemptNumber = task.NextAttemptNumber
	current.RetryFailureKind = task.RetryFailureKind
	current.RetryDelay = task.RetryDelay
	current.Version++
	current.UpdatedAt = task.UpdatedAt
	taskMap[task.TaskID] = current
	return nil
}

func transitionTaskStatus(tasks map[string]map[string]repository.WorkflowTask, transition repository.TaskStatusTransition, nowFn func() time.Time) (repository.WorkflowTask, error) {
	if transition.WorkflowID == "" {
		return repository.WorkflowTask{}, errors.New("inmemory store: empty workflow id")
	}
	if transition.TaskID == "" {
		return repository.WorkflowTask{}, errors.New("inmemory store: empty task id")
	}
	if transition.ToStatus == "" {
		return repository.WorkflowTask{}, errors.New("inmemory store: empty target task status")
	}
	if transition.UpdatedAt.IsZero() {
		transition.UpdatedAt = nowFn()
	}
	transition.UpdatedAt = transition.UpdatedAt.UTC()

	taskMap, ok := tasks[transition.WorkflowID]
	if !ok {
		return repository.WorkflowTask{}, repository.ErrTaskNotFound
	}
	current, ok := taskMap[transition.TaskID]
	if !ok {
		return repository.WorkflowTask{}, repository.ErrTaskNotFound
	}
	// 通过 ExpectedVersion 做乐观锁，避免并发写覆盖。
	if current.Version != transition.ExpectedVersion {
		return repository.WorkflowTask{}, repository.ErrVersionConflict
	}
	if err := repository.ValidateTaskStatusTransition(current.Status, transition.ToStatus); err != nil {
		return repository.WorkflowTask{}, err
	}
	if err := repository.ValidateTaskRetryFields(transition.ToStatus, transition.NextRunAt, transition.NextAttemptNumber, transition.RetryFailureKind, transition.RetryDelay); err != nil {
		return repository.WorkflowTask{}, err
	}

	current.Status = transition.ToStatus
	current.CurrentStep = transition.CurrentStep
	current.Output = transition.Output
	current.Error = transition.Error
	if transition.StartedAt != nil && current.StartedAt == nil {
		ts := transition.StartedAt.UTC()
		current.StartedAt = &ts
	}
	if transition.FinishedAt != nil {
		ts := transition.FinishedAt.UTC()
		current.FinishedAt = &ts
	}
	current.NextRunAt = nil
	if transition.NextRunAt != nil {
		ts := transition.NextRunAt.UTC()
		current.NextRunAt = &ts
	}
	current.NextAttemptNumber = transition.NextAttemptNumber
	current.RetryFailureKind = transition.RetryFailureKind
	current.RetryDelay = transition.RetryDelay
	current.Version++
	current.UpdatedAt = transition.UpdatedAt
	taskMap[transition.TaskID] = current
	return current, nil
}

func createTaskAttempt(workflows map[string]repository.Workflow, tasks map[string]map[string]repository.WorkflowTask, attempts map[string]repository.TaskAttempt, attemptIDs map[string]map[string][]string, attempt repository.TaskAttempt, nowFn func() time.Time) error {
	if attempt.AttemptID == "" || attempt.WorkflowID == "" || attempt.TaskID == "" || attempt.EngineInstanceID == "" {
		return errors.New("inmemory store: task attempt identity is required")
	}
	if attempt.Status == "" {
		attempt.Status = types.TaskAttemptLaunchPending
	}
	if attempt.Status != types.TaskAttemptLaunchPending {
		return fmt.Errorf("inmemory store: new task attempt %q must be LAUNCH_PENDING", attempt.AttemptID)
	}
	if _, ok := workflows[attempt.WorkflowID]; !ok {
		return repository.ErrWorkflowNotFound
	}
	if taskMap := tasks[attempt.WorkflowID]; taskMap == nil || taskMap[attempt.TaskID].TaskID == "" {
		return repository.ErrTaskNotFound
	}
	if _, exists := attempts[attempt.AttemptID]; exists {
		return fmt.Errorf("inmemory store: task attempt %q already exists", attempt.AttemptID)
	}
	if attempt.AttemptNumber == 0 {
		return errors.New("inmemory store: task attempt number is required")
	}
	if attempt.Version == 0 {
		attempt.Version = 1
	}
	if attempt.CreatedAt.IsZero() {
		attempt.CreatedAt = nowFn()
	}
	if attempt.UpdatedAt.IsZero() {
		attempt.UpdatedAt = attempt.CreatedAt
	}
	if attempt.LogReference == "" {
		attempt.LogReference = "attempt:" + attempt.AttemptID
	}

	byTask := attemptIDs[attempt.WorkflowID]
	if byTask == nil {
		byTask = make(map[string][]string)
		attemptIDs[attempt.WorkflowID] = byTask
	}
	for _, id := range byTask[attempt.TaskID] {
		current := attempts[id]
		if current.AttemptNumber == attempt.AttemptNumber {
			return fmt.Errorf("inmemory store: duplicate task attempt number %d", attempt.AttemptNumber)
		}
		if !repository.IsTerminalTaskAttemptStatus(current.Status) {
			return repository.ErrActiveTaskAttempt
		}
	}
	attempts[attempt.AttemptID] = cloneAttempt(attempt)
	byTask[attempt.TaskID] = append(byTask[attempt.TaskID], attempt.AttemptID)
	return nil
}

func transitionTaskAttempt(attempts map[string]repository.TaskAttempt, transition repository.TaskAttemptTransition, nowFn func() time.Time) (repository.TaskAttempt, error) {
	if transition.AttemptID == "" || transition.ToStatus == "" {
		return repository.TaskAttempt{}, errors.New("inmemory store: task attempt transition identity is required")
	}
	if transition.UpdatedAt.IsZero() {
		transition.UpdatedAt = nowFn()
	}
	transition.UpdatedAt = transition.UpdatedAt.UTC()
	current, ok := attempts[transition.AttemptID]
	if !ok {
		return repository.TaskAttempt{}, repository.ErrTaskAttemptNotFound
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
	current.Status = transition.ToStatus
	current.FailureKind = transition.FailureKind
	current.ErrorSummary = transition.ErrorSummary
	current.Output = transition.Output
	if transition.ExitCode != nil {
		value := *transition.ExitCode
		current.ExitCode = &value
	}
	current.ExitSignal = transition.ExitSignal
	if transition.StartedAt != nil && current.StartedAt == nil {
		ts := transition.StartedAt.UTC()
		current.StartedAt = &ts
	}
	if transition.FinishedAt != nil {
		ts := transition.FinishedAt.UTC()
		current.FinishedAt = &ts
	}
	if transition.RecoveredAt != nil {
		ts := transition.RecoveredAt.UTC()
		current.RecoveredAt = &ts
	}
	current.RecoveryReason = transition.RecoveryReason
	current.Version++
	current.UpdatedAt = transition.UpdatedAt
	attempts[transition.AttemptID] = current
	return current, nil
}

func appendTaskLog(workflows map[string]repository.Workflow, tasks map[string]map[string]repository.WorkflowTask, attempts map[string]repository.TaskAttempt, logs map[string][]repository.TaskLog, nextID *uint64, log repository.TaskLog, nowFn func() time.Time) error {
	if log.WorkflowID == "" {
		return errors.New("inmemory store: empty workflow id")
	}
	if log.TaskID == "" {
		return errors.New("inmemory store: empty task id")
	}
	if _, ok := workflows[log.WorkflowID]; !ok {
		return repository.ErrWorkflowNotFound
	}
	taskMap, ok := tasks[log.WorkflowID]
	if !ok {
		return repository.ErrTaskNotFound
	}
	if _, ok := taskMap[log.TaskID]; !ok {
		return repository.ErrTaskNotFound
	}
	if log.AttemptID != "" {
		attempt, ok := attempts[log.AttemptID]
		if !ok {
			return repository.ErrTaskAttemptNotFound
		}
		if attempt.WorkflowID != log.WorkflowID || attempt.TaskID != log.TaskID {
			return errors.New("inmemory store: task log attempt does not match task")
		}
	}
	if log.OccurredAt.IsZero() {
		log.OccurredAt = nowFn()
	}
	if log.CreatedAt.IsZero() {
		log.CreatedAt = log.OccurredAt
	}
	// 递增 ID，确保单实例内日志主键单调增长。
	*nextID = *nextID + 1
	log.ID = *nextID
	logs[log.WorkflowID] = append(logs[log.WorkflowID], log)
	return nil
}

// bumpRevisionLocked 标记一次成功写入。
// 调用方必须持有 s.mu 写锁。
func (s *Store) bumpRevisionLocked() {
	s.revision++
}

func (s *Store) ensureOpen() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return errStoreClosed
	}
	return nil
}

func cloneWorkflows(src map[string]repository.Workflow) map[string]repository.Workflow {
	dst := make(map[string]repository.Workflow, len(src))
	for id, workflow := range src {
		dst[id] = cloneWorkflow(workflow)
	}
	return dst
}

func cloneTasks(src map[string]map[string]repository.WorkflowTask) map[string]map[string]repository.WorkflowTask {
	dst := make(map[string]map[string]repository.WorkflowTask, len(src))
	for workflowID, taskMap := range src {
		inner := make(map[string]repository.WorkflowTask, len(taskMap))
		for taskID, task := range taskMap {
			inner[taskID] = cloneTask(task)
		}
		dst[workflowID] = inner
	}
	return dst
}

func cloneDefinitions(src map[string]repository.WorkflowDefinition) map[string]repository.WorkflowDefinition {
	dst := make(map[string]repository.WorkflowDefinition, len(src))
	for id, definition := range src {
		dst[id] = cloneDefinition(definition)
	}
	return dst
}

func cloneAttemptIDs(src map[string]map[string][]string) map[string]map[string][]string {
	dst := make(map[string]map[string][]string, len(src))
	for workflowID, byTask := range src {
		inner := make(map[string][]string, len(byTask))
		for taskID, ids := range byTask {
			inner[taskID] = append([]string(nil), ids...)
		}
		dst[workflowID] = inner
	}
	return dst
}

func cloneAttempts(src map[string]repository.TaskAttempt) map[string]repository.TaskAttempt {
	dst := make(map[string]repository.TaskAttempt, len(src))
	for id, attempt := range src {
		dst[id] = cloneAttempt(attempt)
	}
	return dst
}

func cloneLogs(src map[string][]repository.TaskLog) map[string][]repository.TaskLog {
	dst := make(map[string][]repository.TaskLog, len(src))
	for workflowID, items := range src {
		copied := make([]repository.TaskLog, len(items))
		copy(copied, items)
		dst[workflowID] = copied
	}
	return dst
}

func cloneWorkflow(workflow repository.Workflow) repository.Workflow {
	cloned := workflow
	// 深拷贝时间指针，避免调用方修改返回对象影响仓储内部状态。
	if workflow.StartedAt != nil {
		ts := workflow.StartedAt.UTC()
		cloned.StartedAt = &ts
	}
	if workflow.FinishedAt != nil {
		ts := workflow.FinishedAt.UTC()
		cloned.FinishedAt = &ts
	}
	if workflow.DeadlineAt != nil {
		ts := workflow.DeadlineAt.UTC()
		cloned.DeadlineAt = &ts
	}
	return cloned
}

func cloneTask(task repository.WorkflowTask) repository.WorkflowTask {
	cloned := task
	// 深拷贝时间指针，避免调用方修改返回对象影响仓储内部状态。
	if task.StartedAt != nil {
		ts := task.StartedAt.UTC()
		cloned.StartedAt = &ts
	}
	if task.FinishedAt != nil {
		ts := task.FinishedAt.UTC()
		cloned.FinishedAt = &ts
	}
	if task.NextRunAt != nil {
		ts := task.NextRunAt.UTC()
		cloned.NextRunAt = &ts
	}
	return cloned
}

func cloneDefinition(definition repository.WorkflowDefinition) repository.WorkflowDefinition {
	cloned := definition
	cloned.SourceYAML = append([]byte(nil), definition.SourceYAML...)
	cloned.Tasks = make([]repository.WorkflowTaskDefinition, len(definition.Tasks))
	for i, task := range definition.Tasks {
		clonedTask := task
		clonedTask.Env = cloneStringMap(task.Env)
		clonedTask.DependsOn = append([]string(nil), task.DependsOn...)
		if task.Timeout != nil {
			timeout := *task.Timeout
			clonedTask.Timeout = &timeout
		}
		clonedTask.Retry = cloneRetryPolicy(task.Retry)
		cloned.Tasks[i] = clonedTask
	}
	return cloned
}

func cloneStringMap(src map[string]string) map[string]string {
	if len(src) == 0 {
		return nil
	}
	cloned := make(map[string]string, len(src))
	for key, value := range src {
		cloned[key] = value
	}
	return cloned
}

func cloneRetryPolicy(policy *types.RetryPolicy) *types.RetryPolicy {
	if policy == nil {
		return nil
	}
	cloned := *policy
	cloned.RetryOn = append([]types.TaskFailureKind(nil), policy.RetryOn...)
	cloned.RetryExitCodes = append([]int(nil), policy.RetryExitCodes...)
	return &cloned
}

func cloneAttempt(attempt repository.TaskAttempt) repository.TaskAttempt {
	cloned := attempt
	if attempt.ExitCode != nil {
		code := *attempt.ExitCode
		cloned.ExitCode = &code
	}
	if attempt.StartedAt != nil {
		ts := attempt.StartedAt.UTC()
		cloned.StartedAt = &ts
	}
	if attempt.FinishedAt != nil {
		ts := attempt.FinishedAt.UTC()
		cloned.FinishedAt = &ts
	}
	if attempt.RecoveredAt != nil {
		ts := attempt.RecoveredAt.UTC()
		cloned.RecoveredAt = &ts
	}
	return cloned
}
