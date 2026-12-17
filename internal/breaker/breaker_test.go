package breaker

import (
	"testing"
	"time"
)

func TestBreakerLifecycle(t *testing.T) {
	now := time.Unix(0, 0)
	b := New(2, 10*time.Second, func() time.Time { return now })
	b.Failure()
	if b.State() != Closed {
		t.Fatal("one failure should not open")
	}
	b.Failure()
	if b.State() != Open || b.Allow() {
		t.Fatal("should be open and fail fast")
	}
	now = now.Add(10 * time.Second)
	if !b.Allow() || b.State() != HalfOpen {
		t.Fatal("after cooldown one trial should pass")
	}
	if b.Allow() {
		t.Fatal("only one trial at a time in half-open")
	}
	b.Failure()
	if b.State() != Open {
		t.Fatal("failed trial reopens")
	}
	now = now.Add(10 * time.Second)
	b.Allow()
	b.Success()
	if b.State() != Closed || !b.Allow() {
		t.Fatal("successful trial closes")
	}
}
