// Package cache is a fixed-capacity LRU with per-entry expiry.
//
// LLM calls are slow (seconds) and cost money; identical requests (same
// model, messages and settings) are common in practice: retries, test
// suites, popular prompts. The gateway caches non-streaming responses keyed
// by a SHA-256 of the normalized request. Only requests that ask for
// deterministic output (temperature 0) are cached by default, since a
// sampled answer should not be replayed to every caller.
//
// Structure: hash map for O(1) lookup + doubly linked list for recency, the
// same design as a classic LRU cache, plus a TTL check on read.
package cache

import (
	"container/list"
	"sync"
	"time"
)

type entry[V any] struct {
	key     string
	value   V
	expires time.Time
}

type LRU[V any] struct {
	mu    sync.Mutex
	cap   int
	ttl   time.Duration
	ll    *list.List
	items map[string]*list.Element
	now   func() time.Time
}

func New[V any](capacity int, ttl time.Duration, now func() time.Time) *LRU[V] {
	if now == nil {
		now = time.Now
	}
	return &LRU[V]{cap: capacity, ttl: ttl, ll: list.New(), items: map[string]*list.Element{}, now: now}
}

func (c *LRU[V]) Get(key string) (V, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var zero V
	el, ok := c.items[key]
	if !ok {
		return zero, false
	}
	e := el.Value.(*entry[V])
	if c.now().After(e.expires) {
		c.ll.Remove(el)
		delete(c.items, key)
		return zero, false
	}
	c.ll.MoveToFront(el)
	return e.value, true
}

func (c *LRU[V]) Put(key string, v V) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[key]; ok {
		e := el.Value.(*entry[V])
		e.value, e.expires = v, c.now().Add(c.ttl)
		c.ll.MoveToFront(el)
		return
	}
	c.items[key] = c.ll.PushFront(&entry[V]{key: key, value: v, expires: c.now().Add(c.ttl)})
	if c.ll.Len() > c.cap {
		oldest := c.ll.Back()
		c.ll.Remove(oldest)
		delete(c.items, oldest.Value.(*entry[V]).key)
	}
}

func (c *LRU[V]) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ll.Len()
}
