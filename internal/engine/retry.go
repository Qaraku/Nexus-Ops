package engine

import (
	"fmt"
	"math"
	"time"

	"github.com/nexus-ops/nexus-ops/internal/orchestrator"
	"github.com/nexus-ops/nexus-ops/internal/repository"
	"github.com/nexus-ops/nexus-ops/pkg/types"
)

// retryPlan 是持久化 RETRY_WAIT 记录的内存索引。数据库 task 快照才是事实来源；
// timer 丢失或重复唤醒都不会改变 attempt 创建的原子门槛。
type retryPlan struct {
	workflowID string
	taskID     string
	nextRunAt  time.Time
}

func retryAllowed(policy *types.RetryPolicy, attempt repository.TaskAttempt, result types.TaskResult) bool {
	if result.Success || policy == nil || policy.MaxAttempts <= attempt.AttemptNumber {
		return false
	}
	kind := result.FailureKind
	if kind == types.TaskFailureNone {
		kind = types.TaskFailureExecution
	}
	// 结果或副作用不确定，或已被明确取消时永久禁止自动重试。
	switch kind {
	case types.TaskFailureCancelled, types.TaskFailureLost, types.TaskFailureAbandoned, types.TaskFailureStatePersistence:
		return false
	}
	allowed := false
	for _, configured := range policy.RetryOn {
		if configured == kind {
			allowed = true
			break
		}
	}
	if !allowed {
		return false
	}
	if kind == types.TaskFailureExitNonZero {
		if result.ExitCode == nil {
			return false
		}
		for _, code := range policy.RetryExitCodes {
			if code == *result.ExitCode {
				return true
			}
		}
		return false
	}
	return true
}

func (e *Engine) retryPlanFor(task orchestrator.TaskDef, attempt repository.TaskAttempt, result types.TaskResult, deadline *time.Time) (retryPlan, time.Duration, bool, error) {
	if !retryAllowed(task.Retry, attempt, result) {
		return retryPlan{}, 0, false, nil
	}
	delay, err := retryDelay(task.Retry, attempt.AttemptNumber, e.retryRandom())
	if err != nil {
		return retryPlan{}, 0, false, err
	}
	now := e.nowUTC()
	next := now.Add(delay)
	if deadline != nil && !deadline.After(next) {
		return retryPlan{}, 0, false, nil
	}
	return retryPlan{taskID: task.ID, nextRunAt: next}, delay, true, nil
}

// retryDelay implements bounded exponential backoff. attemptNumber is the
// completed attempt, so attempt 1 uses initial_backoff. Jitter remains inside
// [0, max_backoff] and is injectable through Engine.retryRandom for tests.
func retryDelay(policy *types.RetryPolicy, attemptNumber uint32, random float64) (time.Duration, error) {
	if policy == nil || policy.InitialBackoff <= 0 || policy.MaxBackoff < policy.InitialBackoff || policy.Multiplier < 1 {
		return 0, fmt.Errorf("engine: invalid retry policy")
	}
	base := float64(policy.InitialBackoff)
	for i := uint32(1); i < attemptNumber; i++ {
		if base >= float64(policy.MaxBackoff) || base > float64(math.MaxInt64)/policy.Multiplier {
			base = float64(policy.MaxBackoff)
			break
		}
		base *= policy.Multiplier
		if base > float64(policy.MaxBackoff) {
			base = float64(policy.MaxBackoff)
			break
		}
	}
	if random < 0 {
		random = 0
	}
	if random > 1 {
		random = 1
	}
	factor := 1 + ((2*random)-1)*policy.Jitter
	delay := base * factor
	if delay < 0 {
		delay = 0
	}
	if delay > float64(policy.MaxBackoff) {
		delay = float64(policy.MaxBackoff)
	}
	if delay > float64(math.MaxInt64) {
		return 0, fmt.Errorf("engine: retry delay overflows duration")
	}
	return time.Duration(delay), nil
}

func (e *Engine) nowUTC() time.Time {
	if e.now == nil {
		return time.Now().UTC()
	}
	return e.now().UTC()
}

func (e *Engine) retryRandom() float64 {
	if e.random == nil {
		return 0.5
	}
	return e.random()
}
