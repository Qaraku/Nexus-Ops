package ratelimit

import (
	"sync"
	"testing"
	"time"
)

func TestLimiter_AllowWithinBurst(t *testing.T) {
	lim := New(10, 5)
	// All 5 burst tokens should be available immediately.
	for i := 0; i < 5; i++ {
		if !lim.Allow() {
			t.Fatalf("Allow() #%d: expected true within burst", i)
		}
	}
	// 6th should be rejected (no time to replenish).
	if lim.Allow() {
		t.Fatal("Allow() after burst exhaustion: expected false")
	}
}

func TestLimiter_RefillOverTime(t *testing.T) {
	// 10 tokens/sec, burst of 2 — starts full.
	lim := New(10, 2)
	// Drain the bucket.
	lim.Allow()
	lim.Allow()
	if lim.Allow() {
		t.Fatal("expected bucket to be empty")
	}
	// Wait long enough for at least 1 token to replenish.
	time.Sleep(150 * time.Millisecond) // 10 tok/s * 0.15s = 1.5 tokens
	if !lim.Allow() {
		t.Fatal("expected Allow() to succeed after refill")
	}
}

func TestLimiter_AllowN(t *testing.T) {
	lim := New(100, 10)
	// Request 5 of 10 — should succeed.
	if !lim.AllowN(5) {
		t.Fatal("AllowN(5) should succeed with 10 tokens")
	}
	// Request 6 more — only 5 remain.
	if lim.AllowN(6) {
		t.Fatal("AllowN(6) should fail with only 5 tokens")
	}
	// Request exactly 5 — should succeed.
	if !lim.AllowN(5) {
		t.Fatal("AllowN(5) should succeed with exactly 5 tokens")
	}
}

func TestLimiter_BurstCap(t *testing.T) {
	lim := New(1000, 3)
	// Wait to accumulate far more than burst allows.
	time.Sleep(50 * time.Millisecond) // 1000 * 0.05 = 50, but capped at 3
	allowed := 0
	for lim.Allow() {
		allowed++
		if allowed > 10 {
			t.Fatal("burst cap not enforced")
		}
	}
	if allowed != 3 {
		t.Fatalf("expected 3 tokens (burst cap), got %d", allowed)
	}
}

func TestLimiter_ConcurrentAccess(t *testing.T) {
	// Use rate=0 so no tokens are replenished during the test.
	lim := New(0, 100)
	var wg sync.WaitGroup
	var mu sync.Mutex
	allowed := 0
	// 200 goroutines each try to take a token.
	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if lim.Allow() {
				mu.Lock()
				allowed++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	// Exactly 100 should have been allowed (burst cap, no refill).
	if allowed != 100 {
		t.Fatalf("expected exactly 100 allowed, got %d", allowed)
	}
}

func TestKeyLimiter_PerKeyIsolation(t *testing.T) {
	kl := NewKeyLimiter(10, 2)
	// Key "a" gets 2 tokens.
	if !kl.Allow("a") {
		t.Fatal("key a: first allow should succeed")
	}
	if !kl.Allow("a") {
		t.Fatal("key a: second allow should succeed")
	}
	if kl.Allow("a") {
		t.Fatal("key a: third allow should fail (burst=2)")
	}
	// Key "b" should still have its own 2 tokens.
	if !kl.Allow("b") {
		t.Fatal("key b: first allow should succeed")
	}
	if !kl.Allow("b") {
		t.Fatal("key b: second allow should succeed")
	}
}

func TestKeyLimiter_Len(t *testing.T) {
	kl := NewKeyLimiter(10, 5)
	kl.Allow("x")
	kl.Allow("y")
	kl.Allow("z")
	kl.Allow("x") // duplicate key
	if kl.Len() != 3 {
		t.Fatalf("expected 3 tracked keys, got %d", kl.Len())
	}
}

func TestLimiter_ZeroRate(t *testing.T) {
	// Rate of 0 means no refilling — only burst tokens available.
	lim := New(0, 3)
	for i := 0; i < 3; i++ {
		if !lim.Allow() {
			t.Fatalf("Allow() #%d: expected true from initial burst", i)
		}
	}
	time.Sleep(10 * time.Millisecond)
	if lim.Allow() {
		t.Fatal("expected false after exhaustion with zero rate")
	}
}
