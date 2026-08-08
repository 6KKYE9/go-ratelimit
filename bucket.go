package main

import (
	"errors"
	"sync"
	"time"
)

// 令牌桶。rate 是每秒补多少个，burst 是桶最多装多少
type Bucket struct {
	mu     sync.Mutex
	rate   float64
	burst  float64
	tokens float64
	last   time.Time

	// 测试时替换掉，免得 sleep 拖慢单测
	now func() time.Time
}

func NewBucket(rate, burst float64) (*Bucket, error) {
	if rate <= 0 {
		return nil, errors.New("速率要大于 0")
	}
	if burst <= 0 {
		return nil, errors.New("桶容量要大于 0")
	}
	b := &Bucket{rate: rate, burst: burst, tokens: burst, now: time.Now}
	b.last = b.now()
	return b, nil
}

// 按距离上次的时间差补令牌，补满为止
func (b *Bucket) refill() {
	t := b.now()
	// 系统时间被往回调过的话 elapsed 会是负数，直接当没走时间
	if elapsed := t.Sub(b.last).Seconds(); elapsed > 0 {
		b.tokens += elapsed * b.rate
		if b.tokens > b.burst {
			b.tokens = b.burst
		}
	}
	b.last = t
}

// 取 n 个令牌，取不到就返回 false，不等
func (b *Bucket) AllowN(n float64) bool {
	if n <= 0 {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	// 要的比桶还大，永远等不到，直接拒
	if n > b.burst {
		return false
	}
	b.refill()
	if b.tokens >= n {
		b.tokens -= n
		return true
	}
	return false
}

func (b *Bucket) Allow() bool { return b.AllowN(1) }

// 还要等多久才够 n 个令牌。够了就返回 0
func (b *Bucket) Wait(n float64) (time.Duration, error) {
	if n <= 0 {
		return 0, nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	if n > b.burst {
		return 0, errors.New("要的令牌数超过桶容量，永远等不到")
	}
	b.refill()
	if b.tokens >= n {
		b.tokens -= n
		return 0, nil
	}
	need := n - b.tokens
	b.tokens -= n // 允许透支，排队的人各等各的，不会互相插队
	return time.Duration(need / b.rate * float64(time.Second)), nil
}

// 当前剩多少令牌，调试用
func (b *Bucket) Tokens() float64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refill()
	if b.tokens < 0 {
		return 0
	}
	return b.tokens
}

// 按 key 分别限流，比如按 IP 或者用户 ID
type KeyLimiter struct {
	mu      sync.Mutex
	rate    float64
	burst   float64
	buckets map[string]*Bucket
	now     func() time.Time
}

func NewKeyLimiter(rate, burst float64) (*KeyLimiter, error) {
	if rate <= 0 || burst <= 0 {
		return nil, errors.New("速率和容量都要大于 0")
	}
	return &KeyLimiter{
		rate:    rate,
		burst:   burst,
		buckets: make(map[string]*Bucket),
		now:     time.Now,
	}, nil
}

func (k *KeyLimiter) Allow(key string) bool {
	k.mu.Lock()
	b, ok := k.buckets[key]
	if !ok {
		b, _ = NewBucket(k.rate, k.burst)
		// NewBucket 里 last 用的是真实时钟，这里换成假的，不然 Sweep 会误判
		b.now = k.now
		b.last = k.now()
		k.buckets[key] = b
	}
	k.mu.Unlock()
	return b.Allow()
}

// 清掉长时间没动过的 key，不然 map 会一直涨
func (k *KeyLimiter) Sweep(idle time.Duration) int {
	k.mu.Lock()
	defer k.mu.Unlock()
	cut := k.now().Add(-idle)
	n := 0
	for key, b := range k.buckets {
		b.mu.Lock()
		stale := b.last.Before(cut)
		b.mu.Unlock()
		if stale {
			delete(k.buckets, key)
			n++
		}
	}
	return n
}

func (k *KeyLimiter) Size() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return len(k.buckets)
}
