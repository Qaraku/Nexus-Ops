package ratelimit

import (
	"sync"
	"testing"
	"time"
)

func TestLimiter_AllowWithinBurst(t *testing.T) {
	lim := New(10, 5)
	// 初始应立即可用 5 个突发令牌。
	for i := 0; i < 5; i++ {
		if !lim.Allow() {
			t.Fatalf("Allow() #%d: expected true within burst", i)
		}
	}
	// 第 6 次应被拒绝（尚未来得及补充）。
	if lim.Allow() {
		t.Fatal("Allow() after burst exhaustion: expected false")
	}
}

func TestLimiter_RefillOverTime(t *testing.T) {
	// 每秒 10 个令牌、突发 2，初始满桶。
	lim := New(10, 2)
	// 先耗尽令牌桶。
	lim.Allow()
	lim.Allow()
	if lim.Allow() {
		t.Fatal("expected bucket to be empty")
	}
	// 等待至少补充 1 个令牌。
	time.Sleep(150 * time.Millisecond) // 10 tok/s * 0.15s = 1.5 tokens
	if !lim.Allow() {
		t.Fatal("expected Allow() to succeed after refill")
	}
}

func TestLimiter_AllowN(t *testing.T) {
	lim := New(100, 10)
	// 先申请 5 个，应成功。
	if !lim.AllowN(5) {
		t.Fatal("AllowN(5) should succeed with 10 tokens")
	}
	// 再申请 6 个，此时仅剩 5 个，应失败。
	if lim.AllowN(6) {
		t.Fatal("AllowN(6) should fail with only 5 tokens")
	}
	// 申请恰好 5 个，应成功。
	if !lim.AllowN(5) {
		t.Fatal("AllowN(5) should succeed with exactly 5 tokens")
	}
}

func TestLimiter_BurstCap(t *testing.T) {
	lim := New(1000, 3)
	// 等待足够长时间，理论可补充很多令牌，但仍应被 burst 限制。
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
	// 设置 rate=0，测试期间不会补充令牌。
	lim := New(0, 100)
	var wg sync.WaitGroup
	var mu sync.Mutex
	allowed := 0
	// 200 个 goroutine 并发抢令牌。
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
	// 应恰好放行 100 次（由 burst 决定，且无补充）。
	if allowed != 100 {
		t.Fatalf("expected exactly 100 allowed, got %d", allowed)
	}
}

func TestKeyLimiter_PerKeyIsolation(t *testing.T) {
	kl := NewKeyLimiter(10, 2)
	// key=a 拥有独立桶，先消耗其 2 个令牌。
	if !kl.Allow("a") {
		t.Fatal("key a: first allow should succeed")
	}
	if !kl.Allow("a") {
		t.Fatal("key a: second allow should succeed")
	}
	if kl.Allow("a") {
		t.Fatal("key a: third allow should fail (burst=2)")
	}
	// key=b 不受 key=a 影响，仍应可独立通过 2 次。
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
	kl.Allow("x") // 重复 key 不应增加总数
	if kl.Len() != 3 {
		t.Fatalf("expected 3 tracked keys, got %d", kl.Len())
	}
}

func TestLimiter_ZeroRate(t *testing.T) {
	// rate=0 表示不补充令牌，仅依赖初始 burst。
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
