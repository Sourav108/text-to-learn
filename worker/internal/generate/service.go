// Package generate calls the provider and validates what it returns. Outline
// serves the Kafka outline step; Generate produces a whole course
// synchronously (outline first, then every lesson in parallel) for the
// dev-only POST /v1/generate. Every model output is validated against the full
// contract (contracts/llm) and the semantic rules, whatever the provider was
// sent. Milestone 1 has no retries and no repair: the first invalid output or
// provider error fails the course.
package generate

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"

	"golang.org/x/sync/errgroup"

	"github.com/Sourav108/text-to-learn/worker/internal/contracts"
	"github.com/Sourav108/text-to-learn/worker/internal/llm"
)

// Request is the POST /v1/generate body (contracts/http/generate-request).
type Request struct {
	Topic         string          `json:"topic"`
	TopicNorm     string          `json:"topicNorm"`
	PromptVersion int             `json:"promptVersion"`
	Constraints   llm.Constraints `json:"constraints"`
}

// Usage lists every model call made.
type Usage struct {
	Calls []llm.Call `json:"calls"`
}

// Response is the 200 body (contracts/http/generate-response).
type Response struct {
	Outline json.RawMessage     `json:"outline"`
	Lessons [][]json.RawMessage `json:"lessons"`
	Usage   Usage               `json:"usage"`
}

// Error classes (contracts/http/generate-error error.class).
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

// Failure is a failed generation, with the calls made before it failed.
type Failure struct {
	Class string
	Msg   string
	Usage Usage
}

func (f *Failure) Error() string { return f.Class + ": " + f.Msg }

// Service orchestrates one provider.
type Service struct {
	provider    llm.Provider
	contracts   *contracts.Set
	concurrency int
}

// New returns a Service generating up to concurrency lessons at once.
func New(p llm.Provider, set *contracts.Set, concurrency int) *Service {
	return &Service{provider: p, contracts: set, concurrency: max(1, concurrency)}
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

// Outline generates and validates one course outline: the outline step of
// the Kafka pipeline (course.requested -> course.outlined). It returns the
// compact outline JSON and the usage of every call, or a *Failure carrying
// the usage so far.
func (s *Service) Outline(ctx context.Context, req Request) (json.RawMessage, Usage, error) {
	rec := &recorder{}
	raw, _, err := s.outline(ctx, rec, req)
	if err != nil {
		f := s.classify(ctx, err)
		f.Usage = rec.usage()
		return nil, f.Usage, f
	}
	return raw, rec.usage(), nil
}

func (s *Service) outline(ctx context.Context, rec *recorder, req Request) (json.RawMessage, Outline, error) {
	res, err := s.provider.GenerateOutline(ctx, llm.OutlineRequest{
		Topic: req.Topic, TopicNorm: req.TopicNorm, PromptVersion: req.PromptVersion, Constraints: req.Constraints,
	})
	var outline Outline
	raw, err := s.accept(rec, res, err, contracts.CourseOutline, "outline", &outline, func() []string {
		return checkOutline(outline, req.Constraints)
	})
	return raw, outline, err
}

// Generate returns the whole course or a *Failure. It backs the dev-only
// POST /v1/generate provider smoke test; the API no longer calls it.
func (s *Service) Generate(ctx context.Context, req Request) (*Response, error) {
	rec := &recorder{}
	fail := func(err error) (*Response, error) {
		f := s.classify(ctx, err)
		f.Usage = rec.usage()
		return nil, f
	}

	outlineRaw, outline, err := s.outline(ctx, rec, req)
	if err != nil {
		return fail(err)
	}

	lessons := make([][]json.RawMessage, len(outline.Modules))
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(s.concurrency)
	for m, mod := range outline.Modules {
		lessons[m] = make([]json.RawMessage, len(mod.Lessons))
		titles := make([]string, len(mod.Lessons))
		for l, les := range mod.Lessons {
			titles[l] = les.Title
		}
		for l, les := range mod.Lessons {
			g.Go(func() error {
				siblings := make([]string, 0, len(titles)-1)
				for i, t := range titles {
					if i != l {
						siblings = append(siblings, t)
					}
				}
				res, err := s.provider.GenerateLesson(gctx, llm.LessonRequest{
					TopicNorm: req.TopicNorm, PromptVersion: req.PromptVersion,
					CourseTitle: outline.Title, ModuleTitle: mod.Title, ModuleObjectives: mod.Objectives,
					LessonTitle: les.Title, SiblingLessonTitles: siblings, ModuleIndex: m, LessonIndex: l,
				})
				var parsed Lesson
				raw, err := s.accept(rec, res, err, contracts.LessonContent, fmt.Sprintf("lesson %d.%d", m+1, l+1), &parsed, func() []string {
					return checkLesson(parsed, les.Title)
				})
				if err != nil {
					return err
				}
				lessons[m][l] = raw
				return nil
			})
		}
	}
	if err := g.Wait(); err != nil {
		return fail(err)
	}
	return &Response{Outline: outlineRaw, Lessons: lessons, Usage: rec.usage()}, nil
}

// accept records the call, validates the output against the full contract,
// parses it into dst and runs the semantic checks. It returns compact JSON.
func (s *Service) accept(rec *recorder, res llm.Result, callErr error, contract, what string, dst any, semantic func() []string) (json.RawMessage, error) {
	if callErr != nil {
		if e, ok := llm.AsError(callErr); ok {
			rec.add(e.Call)
		}
		return nil, fmt.Errorf("%s: %w", what, callErr)
	}
	call := res.Call
	if err := s.contracts.Validate(contract, res.Raw); err != nil {
		var ve *contracts.ValidationError
		if errors.As(err, &ve) && ve.Kind == contracts.Syntax {
			call.Outcome = llm.OutcomeInvalidSyntax
			rec.add(call)
			return nil, &Failure{Class: ClassInvalidSyntax, Msg: what + ": response is not valid JSON: " + ve.Detail}
		}
		call.Outcome = llm.OutcomeInvalidSchema
		rec.add(call)
		return nil, &Failure{Class: ClassInvalidSchema, Msg: what + ": " + err.Error()}
	}
	if err := json.Unmarshal(res.Raw, dst); err != nil {
		call.Outcome = llm.OutcomeInvalidSyntax
		rec.add(call)
		return nil, &Failure{Class: ClassInvalidSyntax, Msg: what + ": " + err.Error()}
	}
	if problems := semantic(); len(problems) > 0 {
		call.Outcome = llm.OutcomeInvalidSemantic
		rec.add(call)
		return nil, &Failure{Class: ClassInvalidSemantic, Msg: what + ": " + strings.Join(problems, "; ")}
	}
	call.Outcome = llm.OutcomeOK
	rec.add(call)
	var buf bytes.Buffer
	if err := json.Compact(&buf, res.Raw); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func (s *Service) classify(ctx context.Context, err error) *Failure {
	var f *Failure
	if errors.As(err, &f) {
		return &Failure{Class: f.Class, Msg: f.Msg}
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return &Failure{Class: ClassTimeout, Msg: "generation timed out"}
	}
	if e, ok := llm.AsError(err); ok {
		class := ClassProviderError
		switch e.Outcome {
		case llm.OutcomeRateLimited:
			class = ClassRateLimited
		case llm.OutcomeSafety:
			class = ClassSafety
		}
		return &Failure{Class: class, Msg: err.Error()}
	}
	if errors.Is(err, context.Canceled) {
		return &Failure{Class: ClassInternal, Msg: "generation cancelled"}
	}
	return &Failure{Class: ClassInternal, Msg: err.Error()}
}
