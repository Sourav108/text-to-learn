package ratelimit

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/Sourav108/text-to-learn/worker/internal/llm"
)

type recorder struct {
	mu       sync.Mutex
	waits    []time.Duration
	failOpen int
}

func (r *recorder) Waited(_, _ string, d time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.waits = append(r.waits, d)
}

func (r *recorder) FailedOpen(string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.failOpen++
}

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// newLimiter is a limiter on miniredis whose clock is frozen at start, and
// whose sleep only records: each reservation's wait is what it would sleep.
func newLimiter(t *testing.T, rpm map[string]int) (*Redis, *miniredis.Miniredis, *recorder, *[]time.Duration) {
	t.Helper()
	mr := miniredis.RunT(t)
	mr.SetTime(time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC))
	rec := &recorder{}
	l := New(redis.NewClient(&redis.Options{Addr: mr.Addr()}), rpm, rec, quiet)
	var slept []time.Duration
	var mu sync.Mutex
	l.sleep = func(_ context.Context, d time.Duration) error {
		mu.Lock()
		defer mu.Unlock()
		slept = append(slept, d)
		return nil
	}
	return l, mr, rec, &slept
}

func TestCallsAreSpacedOnePeriodApartInReservationOrder(t *testing.T) {
	// 601 RPM: one slot every 60s/600 = 100ms.
	l, _, rec, slept := newLimiter(t, map[string]int{"gemini": 601})
	for range 4 {
		if err := l.Wait(context.Background(), "gemini", "flash-lite"); err != nil {
			t.Fatal(err)
		}
	}
	want := []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 300 * time.Millisecond}
	if len(*slept) != 3 || (*slept)[0] != want[0] || (*slept)[1] != want[1] || (*slept)[2] != want[2] {
		t.Fatalf("slept %v, want %v (the first call goes at once)", *slept, want)
	}
	if len(rec.waits) != 3 {
		t.Fatalf("waits recorded %v", rec.waits)
	}
	// Models and providers have buckets of their own.
	if err := l.Wait(context.Background(), "gemini", "flash"); err != nil || len(*slept) != 3 {
		t.Fatalf("another model waited: %v %v", err, *slept)
	}
}

func TestNoMinuteEverHoldsMoreThanTheRPM(t *testing.T) {
	const rpm = 15
	l, _, _, slept := newLimiter(t, map[string]int{"gemini": rpm})
	// The clock is frozen, so the reservations reach minutes ahead: allow the wait.
	ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()
	starts := []time.Duration{0} // the first call goes at once
	for i := range 40 {
		if err := l.Wait(ctx, "gemini", "m"); err != nil {
			t.Fatal(err)
		}
		if i > 0 {
			starts = append(starts, (*slept)[i-1])
		}
	}
	for i := range starts {
		n := 0
		for _, s := range starts[i:] {
			if s-starts[i] <= time.Minute { // closed window: the strictest reading
				n++
			}
		}
		if n > rpm {
			t.Fatalf("%d calls in the minute from %v, limit %d", n, starts[i], rpm)
		}
	}
}

func TestASlotBeyondTheDeadlineIsNotReserved(t *testing.T) {
	l, _, _, slept := newLimiter(t, map[string]int{"gemini": 601})
	_ = l.Wait(context.Background(), "gemini", "m") // now
	_ = l.Wait(context.Background(), "gemini", "m") // +100ms
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	err := l.Wait(ctx, "gemini", "m") // +200ms: too late for this caller
	var busy *llm.Busy
	if !errors.As(err, &busy) || busy.Wait != 200*time.Millisecond || busy.Provider != "gemini" {
		t.Fatalf("got %v", err)
	}
	// Nothing was reserved: the next caller gets the same +200ms slot.
	if err := l.Wait(context.Background(), "gemini", "m"); err != nil || (*slept)[len(*slept)-1] != 200*time.Millisecond {
		t.Fatalf("next caller slept %v (%v)", *slept, err)
	}
}

func TestTheBucketRefillsWithTime(t *testing.T) {
	l, mr, _, slept := newLimiter(t, map[string]int{"gemini": 601})
	_ = l.Wait(context.Background(), "gemini", "m")
	mr.SetTime(time.Date(2026, 11, 30, 12, 0, 5, 0, time.UTC)) // 5s later
	_ = l.Wait(context.Background(), "gemini", "m")
	if len(*slept) != 0 {
		t.Fatalf("waited %v after the bucket refilled", *slept)
	}
}

func TestUnpacedProvidersNeverTouchRedis(t *testing.T) {
	l := New(redis.NewClient(&redis.Options{Addr: "127.0.0.1:1"}), map[string]int{"fake": 0}, nil, quiet)
	if err := l.Wait(context.Background(), "fake", "fake-1"); err != nil {
		t.Fatal(err)
	}
	if err := l.Wait(context.Background(), "groq", "m"); err != nil {
		t.Fatal(err)
	}
}

func TestRedisUnavailableFailsOpen(t *testing.T) {
	rec := &recorder{}
	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", DialTimeout: 100 * time.Millisecond, MaxRetries: 0})
	l := New(client, map[string]int{"gemini": 15}, rec, quiet)
	start := time.Now()
	for range 3 {
		if err := l.Wait(context.Background(), "gemini", "m"); err != nil {
			t.Fatalf("not failed open: %v", err)
		}
	}
	if rec.failOpen != 3 || time.Since(start) > 2*time.Second {
		t.Fatalf("failOpen %d after %v", rec.failOpen, time.Since(start))
	}
}

func TestACancelledWaitReturnsTheContextError(t *testing.T) {
	l, _, _, _ := newLimiter(t, map[string]int{"gemini": 601})
	l.sleep = sleepCtx
	_ = l.Wait(context.Background(), "gemini", "m")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := l.Wait(ctx, "gemini", "m"); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
}
