// Package generate calls the provider and validates what it returns. Outline
// serves the Kafka outline step (course.requested -> course.outlined) and
// Lesson the lesson step (lesson.requested -> lesson.completed). Every model
// output is validated against the full contract (contracts/llm) and the
// semantic rules, whatever the provider was sent.
//
// One task is up to RetryPolicy.MaxAttempts attempts. An attempt is one
// generate call and, if its output fails validation (syntax, schema or
// semantic), one Repair call that sends the problems back to the model; only
// if the repair is invalid too does the attempt count as failed. A failed
// attempt is retried after a backoff with full jitter if its error is
// retryable (provider error marked retryable, rate limited, invalid output);
// a terminal error (safety block, non-retryable provider error, timeout of the
// whole task) ends the task at once. So a task makes at most 2 x MaxAttempts
// model calls.
package generate

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"time"

	"github.com/Sourav108/text-to-learn/worker/internal/contracts"
	"github.com/Sourav108/text-to-learn/worker/internal/llm"
)

// Request asks for a course outline (the course.requested payload).
type Request struct {
	Topic         string          `json:"topic"`
	TopicNorm     string          `json:"topicNorm"`
	PromptVersion int             `json:"promptVersion"`
	Constraints   llm.Constraints `json:"constraints"`
	// Delivery is the event envelope's attempt (see llm.Attempt).
	Delivery int `json:"-"`
}

// Usage lists every model call made.
type Usage struct {
	Calls []llm.Call `json:"calls"`
}

// Error classes, reported as error.class in course.outlined and lesson.completed.
const (
	ClassProviderError   = "PROVIDER_ERROR"
	ClassRateLimited     = "RATE_LIMITED"
	ClassSafety          = "SAFETY"
	ClassInvalidSyntax   = "INVALID_SYNTAX"
	ClassInvalidSchema   = "INVALID_SCHEMA"
	ClassInvalidSemantic = "INVALID_SEMANTIC"
	ClassTimeout         = "TIMEOUT"
	ClassInternal        = "INTERNAL"
)

// Failure is a failed task, with the calls made before it failed.
type Failure struct {
	Class string
	Msg   string
	Usage Usage
	// Attempts is how many attempts were made (each a call plus at most one repair).
	Attempts int
	// Retryable means the last error was retryable: the task failed because
	// its attempts ran out. False means a terminal error ended it.
	Retryable bool
	// RetryAfter is the provider's hint for the next attempt (see llm.Error).
	RetryAfter time.Duration
	// FirstFailedAt is when the task's first attempt failed.
	FirstFailedAt time.Time
}

func (f *Failure) Error() string { return f.Class + ": " + f.Msg }

// RetryPolicy bounds a task's attempts and the pauses between them.
type RetryPolicy struct {
	MaxAttempts int
	BaseDelay   time.Duration
	MaxDelay    time.Duration
}

// DefaultRetryPolicy is PLAN.md's: 3 attempts, 2s/4s/8s backoff with full jitter.
func DefaultRetryPolicy() RetryPolicy {
	return RetryPolicy{MaxAttempts: 3, BaseDelay: 2 * time.Second, MaxDelay: 8 * time.Second}
}

// Backoff is the pause after failed attempt n (1-based), given a roll in
// [0,1): full jitter, uniform in [0, min(MaxDelay, BaseDelay * 2^(n-1))).
// Full jitter spreads the retries of many tasks that failed together (a
// provider outage), so they do not come back at the same moment.
func (p RetryPolicy) Backoff(n int, roll float64) time.Duration {
	ceiling := p.BaseDelay
	for i := 1; i < n && ceiling < p.MaxDelay; i++ {
		ceiling *= 2
	}
	ceiling = min(ceiling, p.MaxDelay)
	return time.Duration(roll * float64(ceiling))
}

// Metrics observes retries and repairs. Labels use the task kind ("outline"
// or "lesson").
type Metrics interface {
	// Repair records one repair call's outcome: ok means the repaired output
	// passed validation. The repair success rate is ok / all.
	Repair(kind string, ok bool)
	// Retry records a failed attempt that will be retried, by error class.
	Retry(kind, class string)
	// Served records a task that succeeded, by the provider and model whose
	// output was accepted (the share of lessons served by the failover).
	Served(kind, provider, model string)
}

type noMetrics struct{}

func (noMetrics) Repair(string, bool)           {}
func (noMetrics) Retry(string, string)          {}
func (noMetrics) Served(string, string, string) {}

// Service orchestrates one provider.
type Service struct {
	provider  llm.Provider
	contracts *contracts.Set
	retry     RetryPolicy
	metrics   Metrics
	sleep     func(context.Context, time.Duration) error
	roll      func() float64
	now       func() time.Time
}

// Option configures a Service.
type Option func(*Service)

// WithRetry sets the retry policy (DefaultRetryPolicy otherwise).
func WithRetry(p RetryPolicy) Option { return func(s *Service) { s.retry = p } }

// WithMetrics sets where retries and repairs are reported.
func WithMetrics(m Metrics) Option { return func(s *Service) { s.metrics = m } }

// New returns a Service for one provider.
func New(p llm.Provider, set *contracts.Set, opts ...Option) *Service {
	s := &Service{
		provider: p, contracts: set, retry: DefaultRetryPolicy(), metrics: noMetrics{},
		sleep: sleepCtx, roll: rand.Float64, now: time.Now, //nolint:gosec // jitter, not security
	}
	for _, o := range opts {
		o(s)
	}
	if s.retry.MaxAttempts < 1 {
		s.retry.MaxAttempts = 1
	}
	return s
}

type recorder struct {
	mu    sync.Mutex
	calls []llm.Call
}

func (r *recorder) add(c llm.Call) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, c)
}

func (r *recorder) usage() Usage {
	r.mu.Lock()
	defer r.mu.Unlock()
	return Usage{Calls: append([]llm.Call{}, r.calls...)}
}

// task is one kind of generation: how to call, repair and check it.
type task struct {
	kind     string // "outline" or "lesson"
	contract string
	call     func(ctx context.Context, try int) (llm.Result, error)
	repair   func(ctx context.Context, try int, original []byte, problems []string) (llm.Result, error)
	// semantic parses contract-valid output and returns its semantic problems.
	semantic func(raw []byte) ([]string, error)
}

// Outline generates and validates one course outline: the outline step of
// the Kafka pipeline (course.requested -> course.outlined). It returns the
// compact outline JSON and the usage of every call, or a *Failure carrying
// the usage so far.
func (s *Service) Outline(ctx context.Context, req Request) (json.RawMessage, Usage, error) {
	build := func(try int) llm.OutlineRequest {
		return llm.OutlineRequest{
			Topic: req.Topic, TopicNorm: req.TopicNorm, PromptVersion: req.PromptVersion, Constraints: req.Constraints,
			Attempt: llm.Attempt{Delivery: req.Delivery, Try: try},
		}
	}
	return s.run(ctx, task{
		kind:     "outline",
		contract: contracts.CourseOutline,
		call: func(ctx context.Context, try int) (llm.Result, error) {
			return s.provider.GenerateOutline(ctx, build(try))
		},
		repair: func(ctx context.Context, try int, original []byte, problems []string) (llm.Result, error) {
			r := build(try)
			return s.provider.Repair(ctx, llm.RepairRequest{
				Contract: contracts.CourseOutline, Original: original, Problems: problems, Outline: &r,
			})
		},
		semantic: func(raw []byte) ([]string, error) {
			var o Outline
			if err := json.Unmarshal(raw, &o); err != nil {
				return nil, err
			}
			return checkOutline(o, req.Constraints), nil
		},
	})
}

// Lesson generates and validates one lesson's content: the lesson step of the
// Kafka pipeline (lesson.requested -> lesson.completed). It returns the
// compact content JSON and the usage of every call, or a *Failure carrying
// the usage so far. req.Attempt.Delivery is kept; Try is set per attempt.
func (s *Service) Lesson(ctx context.Context, req llm.LessonRequest) (json.RawMessage, Usage, error) {
	build := func(try int) llm.LessonRequest {
		r := req
		r.Attempt.Try = try
		return r
	}
	return s.run(ctx, task{
		kind:     "lesson",
		contract: contracts.LessonContent,
		call: func(ctx context.Context, try int) (llm.Result, error) {
			return s.provider.GenerateLesson(ctx, build(try))
		},
		repair: func(ctx context.Context, try int, original []byte, problems []string) (llm.Result, error) {
			r := build(try)
			return s.provider.Repair(ctx, llm.RepairRequest{
				Contract: contracts.LessonContent, Original: original, Problems: problems, Lesson: &r,
			})
		},
		semantic: func(raw []byte) ([]string, error) {
			var l Lesson
			if err := json.Unmarshal(raw, &l); err != nil {
				return nil, err
			}
			return checkLesson(l, req.LessonTitle), nil
		},
	})
}

// run makes attempts until one succeeds, a terminal error occurs, or the
// policy's attempts run out.
func (s *Service) run(ctx context.Context, t task) (json.RawMessage, Usage, error) {
	rec := &recorder{}
	var firstFailed time.Time
	for try := 1; ; try++ {
		raw, f := s.attempt(ctx, rec, t, try)
		if f == nil {
			u := rec.usage()
			last := u.Calls[len(u.Calls)-1] // the call whose output was accepted
			s.metrics.Served(t.kind, last.Provider, last.Model)
			return raw, u, nil
		}
		if firstFailed.IsZero() {
			firstFailed = s.now()
		}
		f.Attempts, f.FirstFailedAt = try, firstFailed
		if !f.Retryable || try >= s.retry.MaxAttempts {
			f.Usage = rec.usage()
			return nil, f.Usage, f
		}
		s.metrics.Retry(t.kind, f.Class)
		// A provider's retry-after is a floor: retrying sooner only fails again.
		if err := s.sleep(ctx, max(s.retry.Backoff(try, s.roll()), f.RetryAfter)); err != nil {
			timeout := &Failure{
				Class: ClassTimeout, Attempts: try, FirstFailedAt: firstFailed, Usage: rec.usage(),
				Msg: fmt.Sprintf("%s: timed out waiting to retry after %d attempts; last error %s: %s", t.kind, try, f.Class, f.Msg),
			}
			if !errors.Is(err, context.DeadlineExceeded) {
				timeout.Class, timeout.Msg = ClassInternal, t.kind+": cancelled waiting to retry"
			}
			return nil, timeout.Usage, timeout
		}
	}
}

// attempt is one generate call and, if its output is invalid, one repair.
func (s *Service) attempt(ctx context.Context, rec *recorder, t task, try int) (json.RawMessage, *Failure) {
	res, err := t.call(ctx, try)
	if err != nil {
		return nil, s.callFailure(ctx, rec, t.kind, err)
	}
	raw, invalid := s.check(rec, res, t, t.kind)
	if invalid == nil {
		return raw, nil
	}

	// Invalid output: send the problems back once before the attempt counts as failed.
	rres, err := t.repair(ctx, try, res.Raw, []string{invalid.Msg})
	if err != nil {
		s.metrics.Repair(t.kind, false)
		f := s.callFailure(ctx, rec, t.kind+" repair", err)
		f.Msg += " (repairing " + invalid.Class + ": " + invalid.Msg + ")"
		return nil, f
	}
	raw, f := s.check(rec, rres, t, t.kind+" after repair")
	s.metrics.Repair(t.kind, f == nil)
	return raw, f
}

// check records the call, validates the output against the full contract,
// parses it and runs the semantic checks. It returns compact JSON, or a
// retryable *Failure classed by what failed.
func (s *Service) check(rec *recorder, res llm.Result, t task, what string) (json.RawMessage, *Failure) {
	call := res.Call
	for _, c := range res.Earlier {
		rec.add(c)
	}
	invalid := func(outcome llm.Outcome, class, msg string) (json.RawMessage, *Failure) {
		call.Outcome = outcome
		rec.add(call)
		return nil, &Failure{Class: class, Msg: what + ": " + msg, Retryable: true}
	}
	if err := s.contracts.Validate(t.contract, res.Raw); err != nil {
		var ve *contracts.ValidationError
		if errors.As(err, &ve) && ve.Kind == contracts.Syntax {
			return invalid(llm.OutcomeInvalidSyntax, ClassInvalidSyntax, "response is not valid JSON: "+ve.Detail)
		}
		return invalid(llm.OutcomeInvalidSchema, ClassInvalidSchema, err.Error())
	}
	problems, err := t.semantic(res.Raw)
	if err != nil {
		return invalid(llm.OutcomeInvalidSyntax, ClassInvalidSyntax, err.Error())
	}
	if len(problems) > 0 {
		return invalid(llm.OutcomeInvalidSemantic, ClassInvalidSemantic, strings.Join(problems, "; "))
	}
	call.Outcome = llm.OutcomeOK
	rec.add(call)
	var buf bytes.Buffer
	if err := json.Compact(&buf, res.Raw); err != nil {
		return invalid(llm.OutcomeInvalidSyntax, ClassInvalidSyntax, err.Error())
	}
	return buf.Bytes(), nil
}

// callFailure records a failed call (as far as it is known) and classifies it.
func (s *Service) callFailure(ctx context.Context, rec *recorder, what string, err error) *Failure {
	e, isLLM := llm.AsError(err)
	if isLLM {
		for _, c := range e.Earlier {
			rec.add(c)
		}
		rec.add(e.Call)
	}
	switch {
	case errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded):
		// The whole task's time is up: retrying cannot help.
		return &Failure{Class: ClassTimeout, Msg: what + ": generation timed out"}
	case errors.Is(err, context.Canceled) || ctx.Err() != nil:
		return &Failure{Class: ClassInternal, Msg: what + ": generation cancelled"}
	case isLLM:
		class := ClassProviderError
		switch e.Outcome {
		case llm.OutcomeRateLimited:
			class = ClassRateLimited
		case llm.OutcomeSafety:
			class = ClassSafety
		case llm.OutcomeInvalidSchema:
			class = ClassInvalidSchema // the provider's own schema check rejected the output
		}
		return &Failure{
			Class: class, Msg: what + ": " + err.Error(),
			Retryable: e.Retryable && class != ClassSafety, RetryAfter: e.RetryAfter,
		}
	default:
		return &Failure{Class: ClassInternal, Msg: what + ": " + err.Error()}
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
