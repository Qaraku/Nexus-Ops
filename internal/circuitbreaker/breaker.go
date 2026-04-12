// Package circuitbreaker 实现熔断器模式，
// 用于在工具调用连续失败时阻断请求，避免故障级联放大。
// 熔断器有三种状态：
//
//	Closed   -> 正常放行，请求失败会累计计数
//	Open     -> 立即拒绝请求
//	HalfOpen -> 放行探测请求，根据结果决定恢复或再次熔断
//
// 当失败计数达到阈值后，状态从 Closed 切换到 Open。
// Open 超过冷却时间后切换到 HalfOpen；
// 探测成功则回到 Closed，失败则重新进入 Open。
package circuitbreaker

import (
	"errors"
	"sync"
	"time"
)

// State 表示熔断器当前状态。
type State int

const (
	Closed   State = iota // 正常放行。
	Open                  // 拒绝全部请求。
	HalfOpen              // 放行探测请求。
)

// String 返回状态的可读名称。
func (s State) String() string {
	switch s {
	case Closed:
		return "closed"
	case Open:
		return "open"
	case HalfOpen:
		return "half-open"
	default:
		return "unknown"
	}
}

// ErrOpen 表示熔断器处于 Open，
// 请求在未执行被包装函数时就被直接拒绝。
var ErrOpen = errors.New("circuit breaker is open")

// Config 是 Breaker 的可调参数。
type Config struct {
	// MaxFailures 表示触发熔断的连续失败次数阈值。
	MaxFailures int

	// Timeout 表示 Open 状态保持时长；
	// 超时后会进入 HalfOpen 放行探测请求。
	Timeout time.Duration

	// OnStateChange 是状态迁移回调（可选）。
	// 参数依次为旧状态和新状态。该回调必须非阻塞。
	OnStateChange func(from, to State)
}

// Breaker 是并发安全的熔断器实现。
type Breaker struct {
	cfg Config

	mu          sync.Mutex
	state       State
	failures    int
	lastFailure time.Time
}

// New 使用给定配置创建 Breaker，初始状态为 Closed。
// 对无效配置会应用默认值。
func New(cfg Config) *Breaker {
	if cfg.MaxFailures <= 0 {
		cfg.MaxFailures = 5
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 30 * time.Second
	}
	return &Breaker{cfg: cfg, state: Closed}
}

// State 返回当前熔断器状态。
// 状态是惰性推进的：读取时会顺带触发 Open -> HalfOpen 的超时检查。
func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.currentStateLocked()
}

// Execute 在熔断器允许时执行 fn。
// 当状态为 Open 时直接返回 ErrOpen。
// 执行成功会清零失败计数，执行失败会累加失败计数并可能触发熔断。
func (b *Breaker) Execute(fn func() error) error {
	b.mu.Lock()
	state := b.currentStateLocked()

	switch state {
	case Open:
		b.mu.Unlock()
		return ErrOpen

	case HalfOpen:
		// HalfOpen 放行探测执行；探测成功则恢复，失败则再次熔断。
		// 注意：当前实现不通过额外标记强制“仅单个并发探测”。
		b.mu.Unlock()
		err := fn()
		b.mu.Lock()
		if err != nil {
			b.tripLocked()
			b.mu.Unlock()
			return err
		}
		b.resetLocked()
		b.mu.Unlock()
		return nil

	default: // Closed
		b.mu.Unlock()
		err := fn()
		if err != nil {
			b.mu.Lock()
			b.recordFailureLocked()
			b.mu.Unlock()
			return err
		}
		b.mu.Lock()
		b.resetLocked()
		b.mu.Unlock()
		return nil
	}
}

// currentStateLocked 返回“当前有效状态”。
// 若 Open 已超过 Timeout，会在此处推进到 HalfOpen。
// 必须在持有 b.mu 时调用。
func (b *Breaker) currentStateLocked() State {
	if b.state == Open && time.Since(b.lastFailure) > b.cfg.Timeout {
		b.setState(HalfOpen)
	}
	return b.state
}

// recordFailureLocked 记录一次失败；
// 当失败计数达到阈值时触发 tripLocked。
// 必须在持有 b.mu 时调用。
func (b *Breaker) recordFailureLocked() {
	b.failures++
	b.lastFailure = time.Now()
	if b.failures >= b.cfg.MaxFailures {
		b.tripLocked()
	}
}

// tripLocked 切换到 Open，并刷新最后失败时间。
// 必须在持有 b.mu 时调用。
func (b *Breaker) tripLocked() {
	b.setState(Open)
	b.lastFailure = time.Now()
}

// resetLocked 清零失败计数并切换到 Closed。
// 必须在持有 b.mu 时调用。
func (b *Breaker) resetLocked() {
	b.failures = 0
	b.setState(Closed)
}

// setState 更新状态；若配置了回调则同步触发。
// 调用方通常持有互斥锁，因此回调必须快速返回且不得阻塞。
func (b *Breaker) setState(newState State) {
	old := b.state
	if old == newState {
		return
	}
	b.state = newState
	if b.cfg.OnStateChange != nil {
		b.cfg.OnStateChange(old, newState)
	}
}
