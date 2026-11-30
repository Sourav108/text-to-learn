// Package llm defines the provider adapter interface. Adapters only talk to a
// model and return its raw output; validation against the contracts happens in
// the generate package, for every provider, regardless of what schema the
// adapter sent.
package llm

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Purpose of a call, as recorded in usage (contracts/events/common llmCall.purpose).
type Purpose string

// Call purposes.
const (
	PurposeOutline Purpose = "OUTLINE"
	PurposeLesson  Purpose = "LESSON"
	PurposeRepair  Purpose = "REPAIR"
)

// Outcome of a call (contracts/events/common llmCall.outcome).
type Outcome string

// Call outcomes.
const (
	OutcomeOK              Outcome = "OK"
	OutcomeInvalidSyntax   Outcome = "INVALID_SYNTAX"
	OutcomeInvalidSchema   Outcome = "INVALID_SCHEMA"
	OutcomeInvalidSemantic Outcome = "INVALID_SEMANTIC"
	OutcomeRateLimited     Outcome = "RATE_LIMITED"
	OutcomeError           Outcome = "ERROR"
	OutcomeSafety          Outcome = "SAFETY"
)

// Range is an inclusive bound.
type Range struct {
	Min int `json:"min"`
	Max int `json:"max"`
}

// Constraints bound the course shape.
type Constraints struct {
	Modules          Range `json:"modules"`
	LessonsPerModule Range `json:"lessonsPerModule"`
}

// OutlineRequest asks for a course outline.
type OutlineRequest struct {
	Topic         string
	TopicNorm     string
	PromptVersion int
	Constraints   Constraints
	// Attempt identifies this try; see LessonRequest.
	Attempt Attempt
}

// Attempt identifies one try at a task. Delivery is the event envelope's
// attempt (raised by the API when it re-enqueues a task), Try the worker's
// in-process retry (1-based). Adapters may use it: the fake adapter derives
// its randomness from it, so a retry can succeed where the first try failed
// while a redelivered record (same Delivery, same Try) gives the same result.
type Attempt struct {
	Delivery int
	Try      int
}

// LessonRequest asks for one lesson's content (the lesson.requested payload).
type LessonRequest struct {
	// LessonID and Revision identify the lesson version; adapters may use
	// them (the fake adapter derives its deterministic randomness from them,
	// so a redelivered task gives the same result).
	LessonID            string
	Revision            int
	PromptVersion       int
	CourseTitle         string
	ModuleTitle         string
	ModuleObjectives    []string
	LessonTitle         string
	SiblingLessonTitles []string
	Attempt             Attempt
}

// RepairRequest asks the model to fix output that failed validation.
type RepairRequest struct {
	// Contract is the contracts/ name the output must satisfy.
	Contract string
	// Original is the output that failed.
	Original []byte
	// Problems are the validator's messages.
	Problems []string
	// Outline or Lesson is the original request (exactly one is set), so the
	// model sees what was asked: output that is not even valid JSON may have
	// lost the parts that say it (such as the required lesson title).
	Outline *OutlineRequest
	Lesson  *LessonRequest
}

// Call describes one model call for usage accounting.
type Call struct {
	Purpose          Purpose `json:"purpose"`
	Provider         string  `json:"provider"`
	Model            string  `json:"model"`
	PromptTokens     int     `json:"promptTokens"`
	CompletionTokens int     `json:"completionTokens"`
	LatencyMs        int64   `json:"latencyMs"`
	Outcome          Outcome `json:"outcome"`
}

// Result is the model's raw text output (expected to be JSON) and the call record.
type Result struct {
	Raw  []byte
	Call Call
	// Earlier are calls made inside this one before Call, which did not
	// produce the result: a model or provider that was rate limited or out of
	// quota before another served. Recorded in usage like any other call.
	Earlier []Call
}

// Provider is one LLM backend.
type Provider interface {
	Name() string
	GenerateOutline(ctx context.Context, req OutlineRequest) (Result, error)
	GenerateLesson(ctx context.Context, req LessonRequest) (Result, error)
	Repair(ctx context.Context, req RepairRequest) (Result, error)
}

// Limiter paces calls to a provider (per model) so they stay inside its
// request-per-minute limit. Wait blocks until the call may go, or returns a
// *Busy when the wait would outlast the caller's deadline (then nothing was
// reserved). Implementations fail open: if their store is unavailable they
// return nil.
type Limiter interface {
	Wait(ctx context.Context, provider, model string) error
}

// Busy is a Limiter's answer when the next slot is further away than the
// caller can wait.
type Busy struct {
	Provider, Model string
	Wait            time.Duration
}

func (b *Busy) Error() string {
	return fmt.Sprintf("rate limit: %s %s has no slot for %s", b.Provider, b.Model, b.Wait.Round(time.Millisecond))
}

// Throttled turns a limiter's *Busy into the error an adapter returns: rate
// limited, retryable after the wait. Its Call is recorded with latency 0 and
// no tokens: refused locally, not sent.
func Throttled(purpose Purpose, b *Busy) *Error {
	return &Error{
		Outcome: OutcomeRateLimited, Retryable: true, RetryAfter: b.Wait, Msg: b.Error(),
		Call: Call{Purpose: purpose, Provider: b.Provider, Model: b.Model, Outcome: OutcomeRateLimited},
	}
}

// NoLimit is a Limiter that never waits.
type NoLimit struct{}

// Wait implements Limiter.
func (NoLimit) Wait(context.Context, string, string) error { return nil }

// Error is a failed call. Call is filled in as far as known, so usage can
// still be recorded.
type Error struct {
	Outcome   Outcome
	Retryable bool
	Msg       string
	Call      Call
	// RetryAfter, if positive, is how long the provider asked to wait (a
	// rate limit's retry-after), so a retry sooner is wasted.
	RetryAfter time.Duration
	// Quota means a daily quota is used up (every model, for a provider with
	// several): the provider cannot serve until RetryAfter has passed, so the
	// failover chain trips its breaker until then and moves on.
	Quota bool
	// Earlier are calls made before Call inside the same request (see Result).
	Earlier []Call
}

// Counts reports whether the error counts against the provider's circuit
// breaker: outages, rate limits and rejected requests do; a safety block or
// output that failed the provider's own schema check says nothing about the
// provider's health.
func (e *Error) Counts() bool {
	switch e.Outcome {
	case OutcomeSafety, OutcomeInvalidSyntax, OutcomeInvalidSchema, OutcomeInvalidSemantic:
		return false
	default:
		return true
	}
}

func (e *Error) Error() string {
	return fmt.Sprintf("%s: %s", e.Outcome, e.Msg)
}

// AsError unwraps an *Error.
func AsError(err error) (*Error, bool) {
	var e *Error
	ok := errors.As(err, &e)
	return e, ok
}
