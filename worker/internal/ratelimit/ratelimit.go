// Package ratelimit is the global per-provider rate limiter (PLAN.md: "Workers
// take a token from a global per-provider rate limiter in Redis before each
// call"). Every worker shares one bucket per provider and model in Redis, so
// together they stay inside the provider's requests-per-minute limit however
// many workers and partitions run.
//
// The bucket holds one token and refills at (RPM-1) per minute, so no 60-second
// window ever holds more than RPM calls. A call reserves the next free slot
// atomically (a Lua script on the Redis server clock) and sleeps until it;
// reservations are served in the order they were made. A slot further away
// than the caller can wait is not reserved, and Wait returns *llm.Busy.
//
// It fails open: if Redis is unavailable, calls go through unpaced (counted in
// ttl_worker_rate_limit_fail_open_total). The provider's own 429s, the retry
// loop and the circuit breaker then bound the damage; a limiter that stopped
// all generation while Redis is down would be worse.
package ratelimit

import (
	"context"
	_ "embed"
	"log/slog"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Sourav108/text-to-learn/worker/internal/llm"
)

//go:embed reserve.lua
var reserveLua string

var reserve = redis.NewScript(reserveLua)

// DefaultMaxWait bounds a wait when the context has no deadline.
const DefaultMaxWait = time.Minute

// Metrics observes the limiter.
type Metrics interface {
	// Waited records a call that had to wait for its slot.
	Waited(provider, model string, d time.Duration)
	// FailedOpen records a call let through because Redis was unavailable.
	FailedOpen(provider string)
}

type noMetrics struct{}

func (noMetrics) Waited(string, string, time.Duration) {}
func (noMetrics) FailedOpen(string)                    {}

// Redis is an llm.Limiter backed by Redis.
type Redis struct {
	client  redis.Scripter
	rpm     map[string]int
	metrics Metrics
	log     *slog.Logger
	sleep   func(context.Context, time.Duration) error
}

// New returns a limiter. rpm is the requests-per-minute limit per provider
// (each model of a provider gets its own bucket of that size); a provider
// missing from it, or with 0, is not paced.
func New(client redis.Scripter, rpm map[string]int, m Metrics, log *slog.Logger) *Redis {
	if m == nil {
		m = noMetrics{}
	}
	return &Redis{client: client, rpm: rpm, metrics: m, log: log, sleep: sleepCtx}
}

// Key is the Redis key of a provider's bucket for one model.
func Key(provider, model string) string { return "rl:provider:" + provider + ":" + model }

// Wait implements llm.Limiter.
func (r *Redis) Wait(ctx context.Context, provider, model string) error {
	rpm := r.rpm[provider]
	if rpm <= 0 {
		return nil
	}
	maxWait := DefaultMaxWait
	if deadline, ok := ctx.Deadline(); ok {
		maxWait = time.Until(deadline)
	}
	if maxWait <= 0 {
		return ctx.Err()
	}
	// One token, refilled at (rpm-1)/min: 1 + (rpm-1) = rpm calls in any minute.
	period := time.Minute / time.Duration(max(rpm-1, 1))
	res, err := reserve.Run(ctx, r.client, []string{Key(provider, model)},
		period.Milliseconds(), maxWait.Milliseconds()).Int64Slice()
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		r.metrics.FailedOpen(provider)
		r.log.Warn("rate limiter failed open (Redis unavailable)", "provider", provider, "model", model, "err", err)
		return nil
	}
	if len(res) != 2 {
		r.metrics.FailedOpen(provider)
		r.log.Warn("rate limiter failed open (unexpected script result)", "provider", provider, "result", res)
		return nil
	}
	wait := time.Duration(res[1]) * time.Millisecond
	if res[0] == 0 {
		return &llm.Busy{Provider: provider, Model: model, Wait: wait}
	}
	if wait > 0 {
		r.metrics.Waited(provider, model, wait)
		if err := r.sleep(ctx, wait); err != nil {
			return err
		}
	}
	return nil
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
