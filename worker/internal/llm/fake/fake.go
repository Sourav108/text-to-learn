// Package fake is a deterministic, offline LLM provider for tests and all
// benchmarks. Latency, failure rate and invalid-JSON rate are tunable; every
// call's outcome is derived from (seed, purpose, request identity), so results
// are reproducible regardless of call order or concurrency.
package fake

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"time"

	"github.com/Sourav108/text-to-learn/worker/internal/llm"
	"github.com/Sourav108/text-to-learn/worker/internal/llm/prompt"
)

// Name is the provider name recorded in usage.
const Name = "fake"

// Config tunes the fake provider.
type Config struct {
	Seed uint64
	// Latency is the mean delay per call; Jitter spreads it uniformly by ±Jitter.
	Latency time.Duration
	Jitter  time.Duration
	// FailureRate is the probability [0,1] that a call fails like a provider outage.
	FailureRate float64
	// InvalidJSONRate is the probability [0,1] that a successful call returns truncated JSON.
	InvalidJSONRate float64
	// Model is recorded in usage (default "fake-1"); a second fake in a
	// failover chain is "fake-2", so usage shows which one served.
	Model string
	// Limiter, if set, paces calls like a real provider's (FAKE_RPM).
	Limiter llm.Limiter
}

// Provider implements llm.Provider without any network.
type Provider struct {
	cfg   Config
	sleep func(context.Context, time.Duration) error
}

// New returns a fake provider.
func New(cfg Config) *Provider {
	if cfg.Model == "" {
		cfg.Model = "fake-1"
	}
	return &Provider{cfg: cfg, sleep: sleepCtx}
}

// Name implements llm.Provider.
func (p *Provider) Name() string { return Name }

// GenerateOutline implements llm.Provider.
func (p *Provider) GenerateOutline(ctx context.Context, req llm.OutlineRequest) (llm.Result, error) {
	return p.call(ctx, llm.PurposeOutline, outlineKey(req), prompt.Outline(req), func(r *rand.Rand) any {
		return outline(r, req)
	})
}

// GenerateLesson implements llm.Provider.
func (p *Provider) GenerateLesson(ctx context.Context, req llm.LessonRequest) (llm.Result, error) {
	return p.call(ctx, llm.PurposeLesson, lessonKey(req), prompt.Lesson(req), func(r *rand.Rand) any {
		return lesson(r, req.LessonTitle)
	})
}

// The keys include the attempt, so each try rolls its own failure and
// invalid-JSON dice (a retry can succeed), while a redelivered record (same
// attempt) gives the same result.
func outlineKey(req llm.OutlineRequest) string {
	return fmt.Sprintf("outline|%s|%d|%d|%d", req.TopicNorm, req.PromptVersion, req.Attempt.Delivery, req.Attempt.Try)
}

func lessonKey(req llm.LessonRequest) string {
	return fmt.Sprintf("lesson|%s|%d|%d|%d|%d", req.LessonID, req.Revision, req.PromptVersion, req.Attempt.Delivery, req.Attempt.Try)
}

// Repair implements llm.Provider: it returns a freshly built valid document
// for the original request (subject to the same failure and invalid-JSON
// rates, rolled separately from the call it repairs).
func (p *Provider) Repair(ctx context.Context, req llm.RepairRequest) (llm.Result, error) {
	switch {
	case req.Lesson != nil:
		lr := *req.Lesson
		return p.call(ctx, llm.PurposeRepair, "repair|"+lessonKey(lr), prompt.Repair(req), func(r *rand.Rand) any {
			return lesson(r, lr.LessonTitle)
		})
	case req.Outline != nil:
		or := *req.Outline
		return p.call(ctx, llm.PurposeRepair, "repair|"+outlineKey(or), prompt.Repair(req), func(r *rand.Rand) any {
			return outline(r, or)
		})
	default:
		return llm.Result{}, fmt.Errorf("fake: repair of %s needs the original request", req.Contract)
	}
}

func (p *Provider) call(ctx context.Context, purpose llm.Purpose, key, promptText string, build func(*rand.Rand) any) (llm.Result, error) {
	if p.cfg.Limiter != nil {
		if err := p.cfg.Limiter.Wait(ctx, Name, p.cfg.Model); err != nil {
			var busy *llm.Busy
			if errors.As(err, &busy) {
				return llm.Result{}, llm.Throttled(purpose, busy)
			}
			return llm.Result{}, err
		}
	}
	r := p.rng(key)
	delay := p.cfg.Latency
	if p.cfg.Jitter > 0 {
		delay += time.Duration((r.Float64()*2 - 1) * float64(p.cfg.Jitter))
	}
	if delay < 0 {
		delay = 0
	}
	start := time.Now()
	if err := p.sleep(ctx, delay); err != nil {
		return llm.Result{}, err
	}

	call := llm.Call{
		Purpose:      purpose,
		Provider:     Name,
		Model:        p.cfg.Model,
		PromptTokens: len(promptText) / 4,
		LatencyMs:    time.Since(start).Milliseconds(),
		Outcome:      llm.OutcomeOK,
	}
	// Draw both rolls up front so one rate never shifts the other's sequence.
	failRoll, invalidRoll := r.Float64(), r.Float64()
	if failRoll < p.cfg.FailureRate {
		call.Outcome = llm.OutcomeError
		return llm.Result{}, &llm.Error{Outcome: llm.OutcomeError, Retryable: true, Msg: "fake: injected provider failure", Call: call}
	}

	raw, err := json.Marshal(build(r))
	if err != nil {
		return llm.Result{}, err
	}
	if invalidRoll < p.cfg.InvalidJSONRate {
		raw = raw[:len(raw)/2]
	}
	call.CompletionTokens = len(raw) / 4
	return llm.Result{Raw: raw, Call: call}, nil
}

func (p *Provider) rng(key string) *rand.Rand {
	h := fnv.New64a()
	_, _ = h.Write([]byte(key))
	return rand.New(rand.NewPCG(p.cfg.Seed, h.Sum64())) //nolint:gosec // deterministic test data, not security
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

func shorten(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n-3]) + "..."
}

type outlineDoc struct {
	Title       string      `json:"title"`
	Description string      `json:"description"`
	Modules     []moduleDoc `json:"modules"`
}

type moduleDoc struct {
	Title      string      `json:"title"`
	Objectives []string    `json:"objectives"`
	VideoQuery string      `json:"videoQuery"`
	Lessons    []lessonRef `json:"lessons"`
}

type lessonRef struct {
	Title string `json:"title"`
}

func pick(r *rand.Rand, rg llm.Range, lo, hi int) int {
	minN, maxN := max(rg.Min, lo), min(rg.Max, hi)
	if maxN <= minN {
		return minN
	}
	return minN + r.IntN(maxN-minN+1)
}

func outline(r *rand.Rand, req llm.OutlineRequest) outlineDoc {
	topic := shorten(req.Topic, 60)
	doc := outlineDoc{
		Title:       "Introduction to " + topic,
		Description: "A generated practice course about " + topic + ", produced by the fake provider.",
	}
	modules := pick(r, req.Constraints.Modules, 3, 6)
	for m := 1; m <= modules; m++ {
		mod := moduleDoc{
			Title:      fmt.Sprintf("Module %d: %s, part %d", m, topic, m),
			Objectives: []string{fmt.Sprintf("Explain part %d of %s", m, topic)},
			VideoQuery: shorten(fmt.Sprintf("%s part %d", topic, m), 100),
		}
		lessons := pick(r, req.Constraints.LessonsPerModule, 3, 5)
		for l := 1; l <= lessons; l++ {
			mod.Lessons = append(mod.Lessons, lessonRef{Title: fmt.Sprintf("Lesson %d.%d: %s", m, l, topic)})
		}
		doc.Modules = append(doc.Modules, mod)
	}
	return doc
}

func lesson(r *rand.Rand, title string) map[string]any {
	mcqs := make([]any, 0, 3)
	for q := 1; q <= 3; q++ {
		mcqs = append(mcqs, map[string]any{
			"question":    fmt.Sprintf("Practice question %d for %q?", q, shorten(title, 80)),
			"options":     []string{"First option", "Second option", "Third option", "Fourth option"},
			"answerIndex": r.IntN(4),
			"explanation": "This is the answer chosen by the fake provider.",
		})
	}
	return map[string]any{
		"title":      title,
		"objectives": []string{"Understand the key idea of this lesson"},
		"blocks": []any{
			map[string]any{"type": "heading", "level": 2, "text": "Overview"},
			map[string]any{"type": "paragraph", "text": "This lesson was generated by the fake provider for " + title + "."},
			map[string]any{"type": "code", "language": "bash", "code": "echo \"hello from the fake provider\""},
			map[string]any{"type": "list", "ordered": false, "items": []string{"Deterministic", "Offline", "Valid against the contract"}},
		},
		"mcqs": mcqs,
	}
}
