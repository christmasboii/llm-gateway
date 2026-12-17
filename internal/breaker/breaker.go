// Package breaker implements a circuit breaker per upstream provider.
//
//	Closed     normal; count consecutive failures
//	  │ failures reach threshold
//	  ▼
//	Open       fail fast for `cooldown` without calling the provider
//	  │ cooldown elapsed
//	  ▼
//	Half-open  let ONE trial request through
//	  ├─ success → Closed
//	  └─ failure → Open again
//
// Why: when a provider is down, every request would otherwise wait for a
// timeout before falling back. The breaker skips the dead provider
// immediately and checks periodically whether it has recovered, which also
// stops us from hammering a struggling upstream.
package breaker

import (
	"sync"
	"time"
)

type State int

const (
	Closed State = iota
	Open
	HalfOpen
)

func (s State) String() string {
	return [...]string{"closed", "open", "half_open"}[s]
}

type Breaker struct {
	mu        sync.Mutex
	threshold int
	cooldown  time.Duration
	failures  int
	state     State
	openedAt  time.Time
	trial     bool // a half-open trial request is in flight
	now       func() time.Time
}

func New(threshold int, cooldown time.Duration, now func() time.Time) *Breaker {
	if now == nil {
		now = time.Now
	}
	return &Breaker{threshold: threshold, cooldown: cooldown, now: now}
}

// Allow reports whether a request may be sent now.
func (b *Breaker) Allow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case Closed:
		return true
	case Open:
		if b.now().Sub(b.openedAt) < b.cooldown {
			return false
		}
		b.state = HalfOpen
		b.trial = true
		return true
	default: // HalfOpen
		if b.trial {
			return false
		}
		b.trial = true
		return true
	}
}

func (b *Breaker) Success() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.failures = 0
	b.state = Closed
	b.trial = false
}

func (b *Breaker) Failure() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.trial = false
	if b.state == HalfOpen {
		b.state, b.openedAt = Open, b.now()
		return
	}
	b.failures++
	if b.failures >= b.threshold {
		b.state, b.openedAt = Open, b.now()
	}
}

func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}
