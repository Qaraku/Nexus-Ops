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

const defaultTaskLogLimit = 500

var errStoreClosed = errors.New("inmemory store: store already closed")

// Store 是 repository.Store 的内存实现，主要用于测试与本地开发。
type Store struct {
	mu     sync.RWMutex
	closed bool

	workflows map[string]repository.Workflow
	tasks     map[string]map[string]repository.WorkflowTask
	logs      map[string][]repository.TaskLog
	nextLogID uint64

	now func() time.Time
}

type txStore struct {
	workflows map[string]repository.Workflow
	tasks     map[string]map[string]repository.WorkflowTask
	logs      map[string][]repository.TaskLog
	nextLogID uint64
	now       func() time.Time
}

var _ repository.Store = (*Store)(nil)

func New() *Store {
	return &Store{
		workflows: make(map[string]repository.Workflow),
		tasks:     make(map[string]map[string]repository.WorkflowTask),
		logs:      make(map[string][]repository.TaskLog),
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

	s.mu.RLock()
	tx := &txStore{
		workflows: cloneWorkflows(s.workflows),
		tasks:     cloneTasks(s.tasks),
		logs:      cloneLogs(s.logs),
		nextLogID: s.nextLogID,
		now:       s.now,
	}
	s.mu.RUnlock()

	if err := fn(ctx, tx); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errStoreClosed
	}
	s.workflows = tx.workflows
	s.tasks = tx.tasks
	s.logs = tx.logs
	s.nextLogID = tx.nextLogID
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
	return saveWorkflow(s.workflows, workflow, s.now)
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
	return upsertTask(s.workflows, s.tasks, task, s.now)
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
	return cloneTask(updated), nil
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
	return appendTaskLog(s.logs, &s.nextLogID, log, s.now)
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
	sort.Slice(tasks, func(i, j int) bool { return tasks[i].TaskID < tasks[j].TaskID })
	return tasks, nil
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

	source := s.logs[workflowID]
	if len(source) > limit {
		source = source[:limit]
	}
	logs := make([]repository.TaskLog, len(source))
	copy(logs, source)
	return logs, nil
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

func (tx *txStore) AppendTaskLog(ctx context.Context, log repository.TaskLog) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return appendTaskLog(tx.logs, &tx.nextLogID, log, tx.now)
}

func saveWorkflow(workflows map[string]repository.Workflow, workflow repository.Workflow, nowFn func() time.Time) error {
	if workflow.WorkflowID == "" {
		return errors.New("inmemory store: empty workflow id")
	}
	if _, exists := workflows[workflow.WorkflowID]; exists {
		return fmt.Errorf("inmemory store: workflow %q already exists", workflow.WorkflowID)
	}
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

	current, ok := workflows[transition.WorkflowID]
	if !ok {
		return repository.Workflow{}, repository.ErrWorkflowNotFound
	}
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
		task.Status = types.TaskIdle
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

	taskMap, ok := tasks[transition.WorkflowID]
	if !ok {
		return repository.WorkflowTask{}, repository.ErrTaskNotFound
	}
	current, ok := taskMap[transition.TaskID]
	if !ok {
		return repository.WorkflowTask{}, repository.ErrTaskNotFound
	}
	if current.Version != transition.ExpectedVersion {
		return repository.WorkflowTask{}, repository.ErrVersionConflict
	}
	if err := repository.ValidateTaskStatusTransition(current.Status, transition.ToStatus); err != nil {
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
	current.Version++
	current.UpdatedAt = transition.UpdatedAt
	taskMap[transition.TaskID] = current
	return current, nil
}

func appendTaskLog(logs map[string][]repository.TaskLog, nextID *uint64, log repository.TaskLog, nowFn func() time.Time) error {
	if log.WorkflowID == "" {
		return errors.New("inmemory store: empty workflow id")
	}
	if log.TaskID == "" {
		return errors.New("inmemory store: empty task id")
	}
	if log.OccurredAt.IsZero() {
		log.OccurredAt = nowFn()
	}
	if log.CreatedAt.IsZero() {
		log.CreatedAt = log.OccurredAt
	}
	*nextID = *nextID + 1
	log.ID = *nextID
	logs[log.WorkflowID] = append(logs[log.WorkflowID], log)
	return nil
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
	if workflow.StartedAt != nil {
		ts := workflow.StartedAt.UTC()
		cloned.StartedAt = &ts
	}
	if workflow.FinishedAt != nil {
		ts := workflow.FinishedAt.UTC()
		cloned.FinishedAt = &ts
	}
	return cloned
}

func cloneTask(task repository.WorkflowTask) repository.WorkflowTask {
	cloned := task
	if task.StartedAt != nil {
		ts := task.StartedAt.UTC()
		cloned.StartedAt = &ts
	}
	if task.FinishedAt != nil {
		ts := task.FinishedAt.UTC()
		cloned.FinishedAt = &ts
	}
	return cloned
}
