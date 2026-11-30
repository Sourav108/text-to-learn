package breaker

import (
	"sync"
	"testing"
	"time"
)

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

type recorded struct {
	from, to State
	reason   string
}

func newBreaker(failures int) (*Breaker, *clock, *[]recorded) {
	c := &clock{t: time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)}
	var got []recorded
	var mu sync.Mutex
	b := New(Config{
		Name: "gemini", Failures: failures, OpenFor: 30 * time.Second, Now: c.now,
		OnTransition: func(name string, from, to State, reason string) {
			if name != "gemini" {
				panic(name)
			}
			mu.Lock()
			defer mu.Unlock()
			got = append(got, recorded{from, to, reason})
		},
	})
	return b, c, &got
}

func mustAllow(t *testing.T, b *Breaker) {
	t.Helper()
	if ok, _ := b.Allow(); !ok {
		t.Fatalf("Allow() = false in state %v, want true", b.State())
	}
}

func mustRefuse(t *testing.T, b *Breaker) time.Time {
	t.Helper()
	ok, readyAt := b.Allow()
	if ok {
		t.Fatalf("Allow() = true in state %v, want false", b.State())
	}
	return readyAt
}

func TestOpensOnConsecutiveFailuresOnly(t *testing.T) {
	b, _, got := newBreaker(3)
	for range 2 {
		mustAllow(t, b)
		b.Failure()
	}
	mustAllow(t, b)
	b.Success() // resets the count
	for range 2 {
		mustAllow(t, b)
		b.Failure()
	}
	if b.State() != Closed {
		t.Fatalf("state %v after 2 consecutive failures, want closed", b.State())
	}
	mustAllow(t, b)
	b.Failure()
	if b.State() != Open {
		t.Fatalf("state %v after 3 consecutive failures, want open", b.State())
	}
	if len(*got) != 1 || (*got)[0] != (recorded{Closed, Open, "failures"}) {
		t.Fatalf("transitions %v", *got)
	}
}

func TestHalfOpenAllowsOneProbeAndClosesOnSuccess(t *testing.T) {
	b, c, got := newBreaker(1)
	mustAllow(t, b)
	b.Failure()
	readyAt := mustRefuse(t, b)
	if want := c.now().Add(30 * time.Second); !readyAt.Equal(want) {
		t.Fatalf("readyAt %v, want %v", readyAt, want)
	}

	c.advance(30 * time.Second)
	mustAllow(t, b) // the probe
	if b.State() != HalfOpen {
		t.Fatalf("state %v, want half-open", b.State())
	}
	if r := mustRefuse(t, b); !r.IsZero() {
		t.Fatalf("a second call during the probe got readyAt %v, want zero (ask again soon)", r)
	}
	b.Success()
	if b.State() != Closed {
		t.Fatalf("state %v after the probe succeeded, want closed", b.State())
	}
	mustAllow(t, b)
	want := []recorded{{Closed, Open, "failures"}, {Open, HalfOpen, "timeout"}, {HalfOpen, Closed, "probe_succeeded"}}
	if len(*got) != len(want) {
		t.Fatalf("transitions %v, want %v", *got, want)
	}
	for i := range want {
		if (*got)[i] != want[i] {
			t.Fatalf("transitions %v, want %v", *got, want)
		}
	}
}

func TestAFailedProbeReopens(t *testing.T) {
	b, c, got := newBreaker(1)
	mustAllow(t, b)
	b.Failure()
	c.advance(31 * time.Second)
	mustAllow(t, b)
	b.Failure()
	if b.State() != Open {
		t.Fatalf("state %v, want open", b.State())
	}
	if r := mustRefuse(t, b); !r.Equal(c.now().Add(30 * time.Second)) {
		t.Fatalf("readyAt %v, want OpenFor from the failed probe", r)
	}
	if last := (*got)[len(*got)-1]; last != (recorded{HalfOpen, Open, "probe_failed"}) {
		t.Fatalf("last transition %v", last)
	}
}

func TestReleaseFreesTheProbeWithoutDecidingIt(t *testing.T) {
	b, c, _ := newBreaker(1)
	mustAllow(t, b)
	b.Failure()
	c.advance(30 * time.Second)
	mustAllow(t, b)
	b.Release()
	if b.State() != HalfOpen {
		t.Fatalf("state %v, want still half-open", b.State())
	}
	mustAllow(t, b) // another probe may go
}

func TestTripHoldsOpenUntilTheQuotaResets(t *testing.T) {
	b, c, got := newBreaker(5)
	reset := c.now().Add(6 * time.Hour)
	b.Trip(reset)
	if r := mustRefuse(t, b); !r.Equal(reset) {
		t.Fatalf("readyAt %v, want %v", r, reset)
	}
	b.Trip(c.now().Add(time.Minute)) // an earlier reset does not shorten it
	c.advance(5 * time.Hour)
	mustRefuse(t, b)
	c.advance(time.Hour)
	mustAllow(t, b)
	if (*got)[0] != (recorded{Closed, Open, "quota"}) {
		t.Fatalf("transitions %v", *got)
	}
}

func TestConcurrentUseIsSafe(t *testing.T) {
	b, c, _ := newBreaker(3)
	var wg sync.WaitGroup
	for i := range 50 {
		wg.Go(func() {
			for j := range 100 {
				if ok, _ := b.Allow(); ok {
					if (i+j)%3 == 0 {
						b.Failure()
					} else {
						b.Success()
					}
				}
				c.advance(time.Second)
			}
		})
	}
	wg.Wait()
	// Whatever the interleaving, the breaker ends in a consistent state: one
	// more success through an allowed call always closes it.
	c.advance(time.Minute)
	if ok, _ := b.Allow(); !ok {
		t.Fatalf("state %v: a call was refused after the open timeout", b.State())
	}
	b.Success()
	if b.State() != Closed {
		t.Fatalf("state %v after a successful call, want closed", b.State())
	}
}
