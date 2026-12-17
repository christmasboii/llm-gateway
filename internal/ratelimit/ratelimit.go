// Package ratelimit implements per-key token buckets.
//
// A token bucket holds up to `burst` tokens and refills at `rate` tokens per
// second. A request spends tokens; if there are not enough, it is rejected
// with the time until enough will have refilled (sent as Retry-After).
// Compared with a fixed window ("100 per minute, reset on the minute"), it
// allows short bursts but cannot be gamed by sending 2x at a window boundary.
//
// LLM traffic needs two limits per key:
//   - requests per minute: checked before calling the model
//   - tokens per minute: the true cost is only known after the response, so
//     the bucket is charged afterwards and may go negative ("debt"). The next
//     request is refused until the debt is repaid by refill.
package ratelimit

import (
	"math"
	"sync"
	"time"
)

type Bucket struct {
	mu     sync.Mutex
	rate   float64 // tokens per second
	burst  float64
	tokens float64
	last   time.Time
	now    func() time.Time
}

func NewBucket(perMinute float64, burst float64, now func() time.Time) *Bucket {
	if now == nil {
		now = time.Now
	}
	if burst <= 0 {
		burst = perMinute
	}
	return &Bucket{rate: perMinute / 60, burst: burst, tokens: burst, last: now(), now: now}
}

func (b *Bucket) refill() {
	t := b.now()
	b.tokens = math.Min(b.burst, b.tokens+t.Sub(b.last).Seconds()*b.rate)
	b.last = t
}

// Take spends n tokens if available. Otherwise it spends nothing and returns
// how long until n tokens will be available.
func (b *Bucket) Take(n float64) (bool, time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refill()
	if b.tokens >= n {
		b.tokens -= n
		return true, 0
	}
	if b.rate == 0 {
		return false, time.Hour
	}
	wait := time.Duration((n - b.tokens) / b.rate * float64(time.Second))
	return false, wait
}

// Charge spends n tokens unconditionally (may go negative).
func (b *Bucket) Charge(n float64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refill()
	b.tokens -= n
}

// Limiter holds the request and token buckets for each API key.
type Limiter struct {
	mu      sync.Mutex
	rpm     float64
	tpm     float64
	now     func() time.Time
	buckets map[string]*pair
}

type pair struct{ req, tok *Bucket }

func NewLimiter(requestsPerMinute, tokensPerMinute float64, now func() time.Time) *Limiter {
	return &Limiter{rpm: requestsPerMinute, tpm: tokensPerMinute, now: now, buckets: map[string]*pair{}}
}

func (l *Limiter) get(key string) *pair {
	l.mu.Lock()
	defer l.mu.Unlock()
	p, ok := l.buckets[key]
	if !ok {
		p = &pair{req: NewBucket(l.rpm, 0, l.now), tok: NewBucket(l.tpm, 0, l.now)}
		l.buckets[key] = p
	}
	return p
}

// Allow is called before forwarding a request.
func (l *Limiter) Allow(key string) (bool, time.Duration) {
	p := l.get(key)
	if l.tpm > 0 && p.tok.balance() < 0 {
		// Refuse while the token bucket is in debt from earlier responses.
		return false, p.tok.timeToZero()
	}
	if l.rpm > 0 {
		return p.req.Take(1)
	}
	return true, 0
}

// Record charges the actual tokens used after a response completes.
func (l *Limiter) Record(key string, tokens int) {
	if l.tpm > 0 {
		l.get(key).tok.Charge(float64(tokens))
	}
}

func (b *Bucket) balance() float64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refill()
	return b.tokens
}

func (b *Bucket) timeToZero() time.Duration {
	bal := b.balance()
	if bal >= 0 || b.rate == 0 {
		return 0
	}
	return time.Duration(-bal / b.rate * float64(time.Second))
}
