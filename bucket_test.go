package main

import (
	"sync"
	"testing"
	"time"
)

// 手动推进的假时钟，单测里不用真 sleep
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newClock() *fakeClock {
	return &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func newTestBucket(t *testing.T, rate, burst float64) (*Bucket, *fakeClock) {
	t.Helper()
	c := newClock()
	b, err := NewBucket(rate, burst)
	if err != nil {
		t.Fatal(err)
	}
	b.now = c.Now
	b.last = c.Now()
	return b, c
}

func TestBurstThenEmpty(t *testing.T) {
	b, _ := newTestBucket(t, 1, 3)
	for i := 0; i < 3; i++ {
		if !b.Allow() {
			t.Fatalf("第 %d 次该放行", i+1)
		}
	}
	if b.Allow() {
		t.Error("桶空了还放行")
	}
}

func TestRefill(t *testing.T) {
	b, c := newTestBucket(t, 2, 2)
	b.Allow()
	b.Allow()
	if b.Allow() {
		t.Fatal("这时候该空了")
	}
	c.Advance(500 * time.Millisecond) // 2/s 走半秒补 1 个
	if !b.Allow() {
		t.Error("补了一个令牌，该放行")
	}
	if b.Allow() {
		t.Error("只补了一个，第二次不该过")
	}
}

// 补令牌不能超过桶容量，否则闲置久了会攒出巨量突发
func TestRefillCap(t *testing.T) {
	b, c := newTestBucket(t, 10, 5)
	c.Advance(time.Hour)
	if got := b.Tokens(); got != 5 {
		t.Errorf("令牌该被压到 5，得到 %v", got)
	}
}

// 一次要的比桶还大，得直接拒，不能死等
func TestOverBurst(t *testing.T) {
	b, _ := newTestBucket(t, 1, 3)
	if b.AllowN(5) {
		t.Error("超过桶容量不该放行")
	}
	if _, err := b.Wait(5); err == nil {
		t.Error("超过桶容量的 Wait 该报错")
	}
}

// 系统时间往回调过，不能因为负的 elapsed 把令牌扣没
func TestClockGoesBack(t *testing.T) {
	b, c := newTestBucket(t, 1, 5)
	before := b.Tokens()
	c.Advance(-time.Hour)
	if got := b.Tokens(); got != before {
		t.Errorf("时钟倒退不该改变令牌数: 之前 %v 现在 %v", before, got)
	}
	if !b.Allow() {
		t.Error("时钟倒退后还该能正常放行")
	}
}

func TestWaitDuration(t *testing.T) {
	b, _ := newTestBucket(t, 2, 2)
	if d, _ := b.Wait(2); d != 0 {
		t.Errorf("桶是满的，不该等: %v", d)
	}
	// 再要 1 个，2/s 下应该等 0.5 秒
	d, err := b.Wait(1)
	if err != nil {
		t.Fatal(err)
	}
	if d < 480*time.Millisecond || d > 520*time.Millisecond {
		t.Errorf("等待时间不对: %v", d)
	}
}

// 排队的人各等各的，不能互相插队
func TestWaitQueues(t *testing.T) {
	b, _ := newTestBucket(t, 1, 1)
	b.Wait(1)
	d1, _ := b.Wait(1)
	d2, _ := b.Wait(1)
	if d2 <= d1 {
		t.Errorf("后来的该等更久: d1=%v d2=%v", d1, d2)
	}
}

func TestAllowNZero(t *testing.T) {
	b, _ := newTestBucket(t, 1, 1)
	if !b.AllowN(0) {
		t.Error("要 0 个令牌该直接过")
	}
	if b.Tokens() != 1 {
		t.Error("要 0 个不该扣令牌")
	}
}

func TestBadParams(t *testing.T) {
	if _, err := NewBucket(0, 1); err == nil {
		t.Error("速率 0 该报错")
	}
	if _, err := NewBucket(1, 0); err == nil {
		t.Error("容量 0 该报错")
	}
	if _, err := NewBucket(-1, -1); err == nil {
		t.Error("负数该报错")
	}
}

func TestKeyLimiterIsolated(t *testing.T) {
	c := newClock()
	k, err := NewKeyLimiter(1, 2)
	if err != nil {
		t.Fatal(err)
	}
	k.now = c.Now

	k.Allow("a")
	k.Allow("a")
	if k.Allow("a") {
		t.Error("a 的桶该空了")
	}
	// b 是另一个 key，不该受 a 影响
	if !k.Allow("b") {
		t.Error("b 该有自己的桶")
	}
	if k.Size() != 2 {
		t.Errorf("该有 2 个桶，得到 %d", k.Size())
	}
}

// 不清理的话 map 会无限涨
func TestSweep(t *testing.T) {
	c := newClock()
	k, _ := NewKeyLimiter(1, 2)
	k.now = c.Now

	k.Allow("old")
	c.Advance(10 * time.Minute)
	k.Allow("new")

	if n := k.Sweep(5 * time.Minute); n != 1 {
		t.Errorf("该清掉 1 个，实际清了 %d", n)
	}
	if k.Size() != 1 {
		t.Errorf("清完该剩 1 个，得到 %d", k.Size())
	}
	// new 刚访问过，还在桶里，而且还有余量（burst=2，只用了 1 个）
	if !k.Allow("new") {
		t.Error("活跃的 key 不该被清掉")
	}
}

// 并发下不能超发。本机 CGO 关着跑不了 -race，只能靠总量断言
func TestConcurrentNoOverIssue(t *testing.T) {
	b, _ := newTestBucket(t, 1, 100)
	var wg sync.WaitGroup
	var mu sync.Mutex
	pass := 0
	for i := 0; i < 500; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if b.Allow() {
				mu.Lock()
				pass++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if pass != 100 {
		t.Errorf("总共只该放行 100 个，实际 %d", pass)
	}
}
