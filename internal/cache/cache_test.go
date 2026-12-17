package cache

import (
	"testing"
	"time"
)

func TestLRUEvictsLeastRecentlyUsedAndExpires(t *testing.T) {
	now := time.Unix(0, 0)
	c := New[int](2, time.Minute, func() time.Time { return now })
	c.Put("a", 1)
	c.Put("b", 2)
	c.Get("a")    // a is now most recent
	c.Put("c", 3) // evicts b
	if _, ok := c.Get("b"); ok {
		t.Fatal("b should be evicted")
	}
	if v, ok := c.Get("a"); !ok || v != 1 {
		t.Fatal("a should survive")
	}
	now = now.Add(2 * time.Minute)
	if _, ok := c.Get("a"); ok {
		t.Fatal("a should have expired")
	}
	if c.Len() != 1 {
		t.Fatalf("expired entry should be removed, len=%d", c.Len())
	}
}
