// Package failover puts an ordered list of providers behind one llm.Provider,
// each guarded by its own circuit breaker (PLAN.md: Gemini primary, Groq
// secondary).
//
// Every call goes to the first provider whose breaker allows it, so the
// primary serves whenever it is healthy and traffic fails over while its
// breaker is open:
//
//   - Repeated failure: consecutive provider errors (outage, 5xx, rate limit,
//     rejected request) open the breaker; while it is open (and, half-open,
//     while its single probe is in flight) calls go to the next provider.
//   - Quota exhaustion: an error marked Quota trips the breaker until the
//     quota resets, and the same call moves on to the next provider at once,
//     so it costs the task no attempt.
//   - A rejected request (not retryable: bad key, bad request) moves the same
//     call on to the next provider, since retrying the same one cannot help.
//   - Any other single failure is returned to the caller, whose retry loop
//     backs off and tries again (on whichever provider is then preferred).
//
// When every breaker is open the call waits, within its context, until the
// first one lets a call through; it fails at once only if none will reopen
// before the context's deadline. A short outage of every provider therefore
// delays tasks rather than failing them.
package failover

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Sourav108/text-to-learn/worker/internal/llm"
	"github.com/Sourav108/text-to-learn/worker/internal/llm/breaker"
)

// DefaultQuotaWait is how long a Quota error without a RetryAfter keeps the
// provider's breaker open.
const DefaultQuotaWait = time.Hour

// pollInterval is how often a waiting call looks again while a half-open
// probe is in flight (when it finishes the breaker closes or reopens).
const pollInterval = 100 * time.Millisecond

// Member is one provider in the chain.
type Member struct {
	// Label names the member in metrics and logs: the provider name, made
	// unique when a provider appears twice (fake, fake-2).
	Label    string
	Provider llm.Provider
	Breaker  *breaker.Breaker
}

// Metrics observes failovers.
type Metrics interface {
	// Failover records a call served by a member other than the first, and
	// why the first was passed over: "circuit_open", "quota" or "rejected".
	Failover(from, to, reason string)
}

type noMetrics struct{}

func (noMetrics) Failover(string, string, string) {}

// Chain implements llm.Provider over Members, in order of preference.
type Chain struct {
	members []Member
	metrics Metrics
	now     func() time.Time
	sleep   func(context.Context, time.Duration) error
}

// Option configures a Chain.
type Option func(*Chain)

// WithMetrics sets where failovers are reported.
func WithMetrics(m Metrics) Option { return func(c *Chain) { c.metrics = m } }

// WithClock sets the clock and sleep (tests).
func WithClock(now func() time.Time, sleep func(context.Context, time.Duration) error) Option {
	return func(c *Chain) { c.now, c.sleep = now, sleep }
}

// New returns a chain; members must not be empty.
func New(members []Member, opts ...Option) (*Chain, error) {
	if len(members) == 0 {
		return nil, errors.New("failover: no providers")
	}
	c := &Chain{members: members, metrics: noMetrics{}, now: time.Now, sleep: sleepCtx}
	for _, o := range opts {
		o(c)
	}
	return c, nil
}

// Name implements llm.Provider: the labels in order, e.g. "gemini>groq".
func (c *Chain) Name() string {
	labels := make([]string, len(c.members))
	for i, m := range c.members {
		labels[i] = m.Label
	}
	return strings.Join(labels, ">")
}

// GenerateOutline implements llm.Provider.
func (c *Chain) GenerateOutline(ctx context.Context, req llm.OutlineRequest) (llm.Result, error) {
	return c.do(ctx, func(p llm.Provider) (llm.Result, error) { return p.GenerateOutline(ctx, req) })
}

// GenerateLesson implements llm.Provider.
func (c *Chain) GenerateLesson(ctx context.Context, req llm.LessonRequest) (llm.Result, error) {
	return c.do(ctx, func(p llm.Provider) (llm.Result, error) { return p.GenerateLesson(ctx, req) })
}

// Repair implements llm.Provider. A repair may go to another provider than
// the call it repairs: any model can fix output against the contract.
func (c *Chain) Repair(ctx context.Context, req llm.RepairRequest) (llm.Result, error) {
	return c.do(ctx, func(p llm.Provider) (llm.Result, error) { return p.Repair(ctx, req) })
}

func (c *Chain) do(ctx context.Context, call func(llm.Provider) (llm.Result, error)) (llm.Result, error) {
	var earlier []llm.Call
	for {
		var readyAt time.Time
		probing := false
		skipped := "" // why the first member was passed over
		for i, m := range c.members {
			ok, at := m.Breaker.Allow()
			if !ok {
				if i == 0 {
					skipped = "circuit_open"
				}
				if at.IsZero() {
					probing = true
				} else if readyAt.IsZero() || at.Before(readyAt) {
					readyAt = at
				}
				continue
			}
			res, err := call(m.Provider)
			if err == nil {
				m.Breaker.Success()
				if i > 0 {
					c.metrics.Failover(c.members[0].Label, m.Label, skipped)
				}
				res.Earlier = append(append([]llm.Call{}, earlier...), res.Earlier...)
				return res, nil
			}
			e, isLLM := llm.AsError(err)
			switch {
			case !isLLM:
				// Cancelled, timed out, or a bug: says nothing about the provider.
				m.Breaker.Release()
				return res, err
			case e.Quota:
				wait := e.RetryAfter
				if wait <= 0 {
					wait = DefaultQuotaWait
				}
				m.Breaker.Trip(c.now().Add(wait))
				earlier = append(append(earlier, e.Earlier...), e.Call)
				if i == 0 {
					skipped = "quota"
				}
				if at := c.now().Add(wait); readyAt.IsZero() || at.Before(readyAt) {
					readyAt = at
				}
				continue
			case e.Counts() && !e.Retryable && i < len(c.members)-1:
				// Rejected (bad key, bad request): retrying this provider cannot
				// help, but the next one may accept the same call.
				m.Breaker.Failure()
				earlier = append(append(earlier, e.Earlier...), e.Call)
				if i == 0 {
					skipped = "rejected"
				}
				continue
			case e.Counts():
				m.Breaker.Failure()
			default:
				m.Breaker.Success() // it answered (e.g. a safety block)
			}
			out := *e // never modify the provider's error
			out.Earlier = append(append([]llm.Call{}, earlier...), e.Earlier...)
			return llm.Result{}, &out
		}

		// No provider can take the call now.
		var wait time.Duration
		if !readyAt.IsZero() {
			wait = readyAt.Sub(c.now())
		}
		if probing && (readyAt.IsZero() || wait > pollInterval) {
			wait = pollInterval
		}
		if deadline, ok := ctx.Deadline(); ok && !probing && readyAt.After(deadline) {
			return llm.Result{}, &llm.Error{
				Outcome: llm.OutcomeRateLimited, Quota: true, Earlier: earlier,
				Msg: fmt.Sprintf("failover: every provider (%s) is unavailable until %s, after this task's deadline",
					c.Name(), readyAt.UTC().Format(time.RFC3339)),
			}
		}
		if err := c.sleep(ctx, wait); err != nil {
			return llm.Result{}, fmt.Errorf("failover: waiting for a provider (%s): %w", c.Name(), err)
		}
	}
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
