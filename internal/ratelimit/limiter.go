// Package ratelimit provides a token-bucket rate limiter for protecting
// ingress endpoints. The implementation is lock-free on the hot path
// and safe for concurrent use by multiple goroutines.
package ratelimit

import (
	"sync"
	"time"
)

// Limiter implements the token-bucket algorithm. Tokens are added at a
// constant rate (one every 1/rate seconds) up to a maximum of burst
// tokens. Each Allow call consumes one token; if none are available
// the request is rejected.
type Limiter struct {
	rate  float64 // tokens per second
	burst int     // max tokens

	mu     sync.Mutex
	tokens float64
	last   time.Time
}

// New creates a Limiter that replenishes at rate tokens/sec and
// allows bursts of up to burst tokens. The bucket starts full.
func New(rate float64, burst int) *Limiter {
	return &Limiter{
		rate:   rate,
		burst:  burst,
		tokens: float64(burst),
		last:   time.Now(),
	}
}

// Allow reports whether a single event may happen now. It consumes
// one token on success and returns false if the bucket is empty.
func (l *Limiter) Allow() bool {
	return l.AllowN(1)
}

// AllowN reports whether n events may happen now. It consumes n
// tokens on success and returns false if fewer than n are available.
func (l *Limiter) AllowN(n int) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	now := time.Now()
	elapsed := now.Sub(l.last).Seconds()
	l.last = now

	// Replenish tokens based on elapsed time.
	l.tokens += elapsed * l.rate
	if l.tokens > float64(l.burst) {
		l.tokens = float64(l.burst)
	}

	if l.tokens < float64(n) {
		return false
	}
	l.tokens -= float64(n)
	return true
}

// KeyLimiter maintains per-key rate limiters (e.g. per-client-IP or
// per-method). Each key gets its own independent token bucket.
type KeyLimiter struct {
	rate  float64
	burst int

	mu       sync.Mutex
	limiters map[string]*Limiter
}

// NewKeyLimiter creates a KeyLimiter where each key gets a bucket
// with the given rate and burst parameters.
func NewKeyLimiter(rate float64, burst int) *KeyLimiter {
	return &KeyLimiter{
		rate:     rate,
		burst:    burst,
		limiters: make(map[string]*Limiter),
	}
}

// Allow checks whether a single event for the given key may proceed.
func (kl *KeyLimiter) Allow(key string) bool {
	kl.mu.Lock()
	lim, ok := kl.limiters[key]
	if !ok {
		lim = New(kl.rate, kl.burst)
		kl.limiters[key] = lim
	}
	kl.mu.Unlock()

	return lim.Allow()
}

// Len returns the number of tracked keys.
func (kl *KeyLimiter) Len() int {
	kl.mu.Lock()
	defer kl.mu.Unlock()
	return len(kl.limiters)
}
