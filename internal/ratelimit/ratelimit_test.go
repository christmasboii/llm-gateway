package ratelimit

import (
	"testing"
	"time"
)

type clock struct{ t time.Time }

func (c *clock) now() time.Time          { return c.t }
func (c *clock) advance(d time.Duration) { c.t = c.t.Add(d) }

func TestBucketBurstThenRefill(t *testing.T) {
	c := &clock{t: time.Unix(0, 0)}
	b := NewBucket(60, 3, c.now) // 1 token/sec, burst 3
	for i := 0; i < 3; i++ {
		if ok, _ := b.Take(1); !ok {
			t.Fatalf("burst request %d rejected", i)
		}
	}
	ok, wait := b.Take(1)
	if ok || wait != time.Second {
		t.Fatalf("want reject with 1s wait, got ok=%v wait=%v", ok, wait)
	}
	c.advance(time.Second)
	if ok, _ := b.Take(1); !ok {
		t.Fatal("should refill after 1s")
	}
}

func TestTokenDebtBlocksUntilRepaid(t *testing.T) {
	c := &clock{t: time.Unix(0, 0)}
	l := NewLimiter(0, 600, c.now) // 600 tokens/min = 10/s
	if ok, _ := l.Allow("k"); !ok {
		t.Fatal("first request should pass")
	}
	l.Record("k", 700) // response was bigger than the whole budget: -100
	ok, wait := l.Allow("k")
	if ok || wait != 10*time.Second {
		t.Fatalf("want 10s wait for debt, got ok=%v wait=%v", ok, wait)
	}
	c.advance(10 * time.Second)
	if ok, _ := l.Allow("k"); !ok {
		t.Fatal("debt should be repaid")
	}
}
