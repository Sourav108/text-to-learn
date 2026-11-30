// Package breaker is a circuit breaker for one LLM provider.
//
// Closed: calls go through; Failures consecutive failures open it. Open: no
// calls until OpenFor has passed (or, after Trip, until the given time: a
// daily quota stays open until it resets). Then half-open: one probe call at a
// time; its success closes the breaker, its failure opens it again for
// OpenFor.
//
// It is written here rather than taken from sony/gobreaker because a quota
// must hold the breaker open until a specific time, which gobreaker's fixed
// open timeout cannot express.
package breaker

import (
	"sync"
	"time"
)

// State of a breaker.
type State int

// Breaker states. The values are what the state gauge reports.
const (
	Closed   State = 0
	HalfOpen State = 1
	Open     State = 2
)

func (s State) String() string {
	switch s {
	case Closed:
		return "closed"
	case HalfOpen:
		return "half_open"
	default:
		return "open"
	}
}

// Config configures a breaker.
type Config struct {
	// Name identifies the provider in transitions.
	Name string
	// Failures is how many consecutive failures open the breaker (>= 1).
	Failures int
	// OpenFor is how long it stays open before a half-open probe.
	OpenFor time.Duration
	// OnTransition, if set, is called (outside the lock) on every state change
	// with the reason: "failures", "quota", "probe_failed", "probe_succeeded"
	// or "timeout" (open -> half-open).
	OnTransition func(name string, from, to State, reason string)
	// Now is the clock (time.Now if nil).
	Now func() time.Time
}

// Breaker is safe for concurrent use.
type Breaker struct {
	cfg Config

	mu        sync.Mutex
	state     State
	failures  int
	openUntil time.Time
	probing   bool
}

// New returns a closed breaker.
func New(cfg Config) *Breaker {
	if cfg.Failures < 1 {
		cfg.Failures = 1
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Breaker{cfg: cfg}
}

// Name is the provider the breaker guards.
func (b *Breaker) Name() string { return b.cfg.Name }

type transition struct {
	from, to State
	reason   string
}

// Allow reports whether a call may go through now. When it returns true the
// caller must report the call's result with Success or Failure (or Release if
// the call was never made). When it returns false, ReadyAt says when to ask
// again (zero: a probe is in flight, ask again soon).
func (b *Breaker) Allow() (ok bool, readyAt time.Time) {
	b.mu.Lock()
	var t *transition
	switch b.state {
	case Closed:
		ok = true
	case Open:
		if now := b.cfg.Now(); now.Before(b.openUntil) {
			readyAt = b.openUntil
			break
		}
		t = b.set(HalfOpen, "timeout")
		fallthrough
	case HalfOpen:
		if !b.probing {
			b.probing, ok = true, true
		}
	}
	b.mu.Unlock()
	b.notify(t)
	return ok, readyAt
}

// Success reports a call that worked.
func (b *Breaker) Success() {
	b.mu.Lock()
	var t *transition
	b.failures = 0
	if b.state == HalfOpen {
		b.probing = false
		t = b.set(Closed, "probe_succeeded")
	}
	b.mu.Unlock()
	b.notify(t)
}

// Failure reports a call that failed in a way that counts against the
// provider (an outage, not invalid output).
func (b *Breaker) Failure() {
	b.mu.Lock()
	var t *transition
	switch b.state {
	case HalfOpen:
		b.probing = false
		b.openUntil = b.cfg.Now().Add(b.cfg.OpenFor)
		t = b.set(Open, "probe_failed")
	case Closed:
		b.failures++
		if b.failures >= b.cfg.Failures {
			b.openUntil = b.cfg.Now().Add(b.cfg.OpenFor)
			t = b.set(Open, "failures")
		}
	case Open:
		// A call allowed before the breaker opened: it is already open.
	}
	b.mu.Unlock()
	b.notify(t)
}

// Release returns an allowed call that was never made (or whose outcome says
// nothing about the provider, such as invalid output or the caller giving up).
func (b *Breaker) Release() {
	b.mu.Lock()
	if b.state == HalfOpen {
		b.probing = false
	}
	b.mu.Unlock()
}

// Trip opens the breaker until the given time (a quota's reset), whatever its
// state. An earlier time than a current opening is ignored.
func (b *Breaker) Trip(until time.Time) {
	b.mu.Lock()
	var t *transition
	b.probing = false
	b.failures = 0
	if until.After(b.openUntil) {
		b.openUntil = until
	}
	if b.state != Open {
		t = b.set(Open, "quota")
	}
	b.mu.Unlock()
	b.notify(t)
}

// Failing reports whether the provider's last counted call failed: the
// breaker is open or half-open, or closed with failures since the last
// success.
func (b *Breaker) Failing() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state != Closed || b.failures > 0
}

// State is the current state (Open stays Open until the next Allow after it
// times out).
func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}

func (b *Breaker) set(to State, reason string) *transition {
	t := &transition{from: b.state, to: to, reason: reason}
	b.state = to
	if to != Closed {
		b.failures = 0
	}
	return t
}

func (b *Breaker) notify(t *transition) {
	if t != nil && b.cfg.OnTransition != nil {
		b.cfg.OnTransition(b.cfg.Name, t.from, t.to, t.reason)
	}
}
