// Package ratelimit 提供基于令牌桶的限流器，
// 用于保护系统入口端点。
package ratelimit

import (
	"sync"
	"time"
)

// Limiter 实现令牌桶算法。
// 令牌按固定速率补充（每秒 rate 个），上限为 burst；
// 每次 Allow 成功会消耗令牌，不足时拒绝请求。
type Limiter struct {
	rate  float64 // 每秒补充 token 数
	burst int     // 桶最大 token 数

	mu     sync.Mutex
	tokens float64
	last   time.Time
}

// New 创建 Limiter。
// 令牌补充速率为 rate，突发上限为 burst，初始令牌桶为满。
func New(rate float64, burst int) *Limiter {
	return &Limiter{
		rate:   rate,
		burst:  burst,
		tokens: float64(burst),
		last:   time.Now(),
	}
}

// Allow 判断当前是否允许 1 个事件通过。
// 成功时消耗 1 个 token，桶为空时返回 false。
func (l *Limiter) Allow() bool {
	return l.AllowN(1)
}

// AllowN 判断当前是否允许 n 个事件通过。
// 成功时消耗 n 个 token，若 token 不足则返回 false。
func (l *Limiter) AllowN(n int) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	now := time.Now()
	elapsed := now.Sub(l.last).Seconds()
	l.last = now

	// 根据经过时间补充令牌。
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

// KeyLimiter 维护按 key 维度的独立限流器（如按客户端 IP、方法名）。
type KeyLimiter struct {
	rate  float64
	burst int

	mu       sync.Mutex
	limiters map[string]*Limiter
}

// NewKeyLimiter 创建 KeyLimiter。
// 每个 key 都会分配一个独立的 rate/burst 令牌桶。
func NewKeyLimiter(rate float64, burst int) *KeyLimiter {
	return &KeyLimiter{
		rate:     rate,
		burst:    burst,
		limiters: make(map[string]*Limiter),
	}
}

// Allow 检查指定 key 的单次事件是否允许通过。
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

// Len 返回当前被追踪的 key 数量。
func (kl *KeyLimiter) Len() int {
	kl.mu.Lock()
	defer kl.mu.Unlock()
	return len(kl.limiters)
}
