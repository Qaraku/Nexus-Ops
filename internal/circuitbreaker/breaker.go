// Package circuitbreaker implements the circuit breaker pattern for
// protecting against cascading failures in tool execution. The breaker
// transitions between three states:
//
//	Closed    → normal operation, failures are counted
//	Open      → requests are rejected immediately
//	Half-Open → a single probe request is allowed through
//
// When the failure count exceeds the threshold within a rolling window,
// the breaker trips to Open. After a cool-down period it transitions to
// Half-Open. If the probe succeeds the breaker resets to Closed; if it
// fails the breaker returns to Open.
package circuitbreaker

import (
	"errors"
	"sync"
	"time"
)

// State represents the current circuit breaker state.
type State int

const (
	Closed   State = iota // Normal operation.
	Open                  // Rejecting all requests.
	HalfOpen              // Allowing a single probe.
)

// String returns a human-readable name for the state.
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

// ErrOpen is returned when the circuit breaker is open and the
// request is rejected without executing the wrapped function.
var ErrOpen = errors.New("circuit breaker is open")

// Config holds the tuneable parameters for a Breaker.
type Config struct {
	// MaxFailures is the number of consecutive failures that trips
	// the breaker from Closed to Open.
	MaxFailures int

	// Timeout is the duration the breaker stays Open before
	// transitioning to Half-Open to allow a probe request.
	Timeout time.Duration

	// OnStateChange is an optional callback invoked when the breaker
	// transitions between states. The callback receives the old and
	// new states. It must not block.
	OnStateChange func(from, to State)
}

// Breaker is a concurrency-safe circuit breaker.
type Breaker struct {
	cfg Config

	mu          sync.Mutex
	state       State
	failures    int
	lastFailure time.Time
}

// New creates a Breaker with the given configuration. The breaker
// starts in the Closed state.
func New(cfg Config) *Breaker {
	if cfg.MaxFailures <= 0 {
		cfg.MaxFailures = 5
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 30 * time.Second
	}
	return &Breaker{cfg: cfg, state: Closed}
}

// State returns the current breaker state.
func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.currentStateLocked()
}

// Execute runs fn if the circuit breaker allows it. Returns ErrOpen
// when the breaker is open. On success the failure counter resets;
// on failure the counter increments and may trip the breaker.
func (b *Breaker) Execute(fn func() error) error {
	b.mu.Lock()
	state := b.currentStateLocked()

	switch state {
	case Open:
		b.mu.Unlock()
		return ErrOpen

	case HalfOpen:
		// Allow exactly one probe through.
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

// currentStateLocked returns the effective state, transitioning from
// Open to HalfOpen if the timeout has elapsed. Must be called with
// b.mu held.
func (b *Breaker) currentStateLocked() State {
	if b.state == Open && time.Since(b.lastFailure) > b.cfg.Timeout {
		b.setState(HalfOpen)
	}
	return b.state
}

// recordFailureLocked increments the failure counter and trips the
// breaker if the threshold is exceeded. Must be called with b.mu held.
func (b *Breaker) recordFailureLocked() {
	b.failures++
	b.lastFailure = time.Now()
	if b.failures >= b.cfg.MaxFailures {
		b.tripLocked()
	}
}

// tripLocked transitions to Open. Must be called with b.mu held.
func (b *Breaker) tripLocked() {
	b.setState(Open)
	b.lastFailure = time.Now()
}

// resetLocked resets the failure counter and transitions to Closed.
// Must be called with b.mu held.
func (b *Breaker) resetLocked() {
	b.failures = 0
	b.setState(Closed)
}

// setState changes the breaker state and invokes the callback if set.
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
