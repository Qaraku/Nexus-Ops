package circuitbreaker

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var errFail = errors.New("tool failure")

func TestBreaker_ClosedAllowsRequests(t *testing.T) {
	cb := New(Config{MaxFailures: 3, Timeout: time.Second})
	err := cb.Execute(func() error { return nil })
	if err != nil {
		t.Fatalf("expected nil, got %v", err)
	}
	if cb.State() != Closed {
		t.Fatalf("expected Closed, got %s", cb.State())
	}
}

func TestBreaker_TripsAfterMaxFailures(t *testing.T) {
	cb := New(Config{MaxFailures: 3, Timeout: time.Second})
	for i := 0; i < 3; i++ {
		_ = cb.Execute(func() error { return errFail })
	}
	if cb.State() != Open {
		t.Fatalf("expected Open after 3 failures, got %s", cb.State())
	}
}

func TestBreaker_OpenRejectsImmediately(t *testing.T) {
	cb := New(Config{MaxFailures: 1, Timeout: time.Second})
	_ = cb.Execute(func() error { return errFail })
	called := false
	err := cb.Execute(func() error {
		called = true
		return nil
	})
	if !errors.Is(err, ErrOpen) {
		t.Fatalf("expected ErrOpen, got %v", err)
	}
	if called {
		t.Fatal("function should not be called when breaker is open")
	}
}

func TestBreaker_HalfOpenAfterTimeout(t *testing.T) {
	cb := New(Config{MaxFailures: 1, Timeout: 50 * time.Millisecond})
	_ = cb.Execute(func() error { return errFail })
	if cb.State() != Open {
		t.Fatalf("expected Open, got %s", cb.State())
	}
	time.Sleep(60 * time.Millisecond)
	if cb.State() != HalfOpen {
		t.Fatalf("expected HalfOpen after timeout, got %s", cb.State())
	}
}

func TestBreaker_HalfOpenSuccess_ResetsToClose(t *testing.T) {
	cb := New(Config{MaxFailures: 1, Timeout: 50 * time.Millisecond})
	// Trip the breaker.
	_ = cb.Execute(func() error { return errFail })
	// Wait for half-open.
	time.Sleep(60 * time.Millisecond)
	// Successful probe should reset to Closed.
	err := cb.Execute(func() error { return nil })
	if err != nil {
		t.Fatalf("probe should succeed: %v", err)
	}
	if cb.State() != Closed {
		t.Fatalf("expected Closed after successful probe, got %s", cb.State())
	}
}

func TestBreaker_HalfOpenFailure_ReturnsToOpen(t *testing.T) {
	cb := New(Config{MaxFailures: 1, Timeout: 50 * time.Millisecond})
	_ = cb.Execute(func() error { return errFail })
	time.Sleep(60 * time.Millisecond)
	// Failed probe should trip again.
	_ = cb.Execute(func() error { return errFail })
	if cb.State() != Open {
		t.Fatalf("expected Open after failed probe, got %s", cb.State())
	}
}

func TestBreaker_SuccessResetsFailureCount(t *testing.T) {
	cb := New(Config{MaxFailures: 3, Timeout: time.Second})
	// 2 failures, then a success.
	_ = cb.Execute(func() error { return errFail })
	_ = cb.Execute(func() error { return errFail })
	_ = cb.Execute(func() error { return nil })
	// 2 more failures should not trip (count was reset).
	_ = cb.Execute(func() error { return errFail })
	_ = cb.Execute(func() error { return errFail })
	if cb.State() != Closed {
		t.Fatalf("expected Closed (count reset), got %s", cb.State())
	}
}

func TestBreaker_OnStateChangeCallback(t *testing.T) {
	var transitions []struct{ from, to State }
	cb := New(Config{
		MaxFailures: 2,
		Timeout:     50 * time.Millisecond,
		OnStateChange: func(from, to State) {
			transitions = append(transitions, struct{ from, to State }{from, to})
		},
	})
	// Trip: Closed -> Open.
	_ = cb.Execute(func() error { return errFail })
	_ = cb.Execute(func() error { return errFail })
	if len(transitions) != 1 || transitions[0].from != Closed || transitions[0].to != Open {
		t.Fatalf("expected [Closed->Open], got %v", transitions)
	}
	// Wait for Half-Open check.
	time.Sleep(60 * time.Millisecond)
	_ = cb.State() // triggers Open -> HalfOpen
	if len(transitions) != 2 || transitions[1].from != Open || transitions[1].to != HalfOpen {
		t.Fatalf("expected [Open->HalfOpen], got %v", transitions)
	}
	// Successful probe: HalfOpen -> Closed.
	_ = cb.Execute(func() error { return nil })
	if len(transitions) != 3 || transitions[2].from != HalfOpen || transitions[2].to != Closed {
		t.Fatalf("expected [HalfOpen->Closed], got %v", transitions)
	}
}

func TestBreaker_ConcurrentAccess(t *testing.T) {
	cb := New(Config{MaxFailures: 50, Timeout: time.Second})
	var wg sync.WaitGroup
	var rejected atomic.Int64
	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			err := cb.Execute(func() error {
				if n%3 == 0 {
					return errFail
				}
				return nil
			})
			if errors.Is(err, ErrOpen) {
				rejected.Add(1)
			}
		}(i)
	}
	wg.Wait()
	// The breaker should have eventually tripped due to ~67 failures.
	// Some requests may have been rejected. Just verify no panics.
	t.Logf("rejected: %d, final state: %s", rejected.Load(), cb.State())
}

func TestBreaker_StateString(t *testing.T) {
	tests := []struct {
		s    State
		want string
	}{
		{Closed, "closed"},
		{Open, "open"},
		{HalfOpen, "half-open"},
		{State(99), "unknown"},
	}
	for _, tt := range tests {
		if got := tt.s.String(); got != tt.want {
			t.Errorf("State(%d).String() = %q, want %q", tt.s, got, tt.want)
		}
	}
}

func TestBreaker_DefaultConfig(t *testing.T) {
	// Zero-value config should get sensible defaults.
	cb := New(Config{})
	if cb.cfg.MaxFailures != 5 {
		t.Fatalf("expected default MaxFailures=5, got %d", cb.cfg.MaxFailures)
	}
	if cb.cfg.Timeout != 30*time.Second {
		t.Fatalf("expected default Timeout=30s, got %v", cb.cfg.Timeout)
	}
}
