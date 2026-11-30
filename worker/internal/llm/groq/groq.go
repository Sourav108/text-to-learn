// Package groq is the Groq adapter (OpenAI-compatible chat completions with
// strict structured output), the failover behind Gemini.
//
// The response schema is derived at startup from contracts/llm via
// schema.Derive with Profile (strict mode); nothing is hand-maintained.
// Groq's output is still validated against the full contract by the caller.
//
// Groq's free-tier limits are per model, so the adapter is configured with an
// ordered model list and moves down it when a model answers 429: a model over
// its per-minute limit is set aside until its retry-after, a model out of its
// daily quota until the quota resets. Only when every model is set aside does
// the adapter fail, and it reports Quota (so the failover chain trips Groq's
// breaker) only if every model is out of its daily quota.
package groq

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Sourav108/text-to-learn/worker/internal/contracts"
	"github.com/Sourav108/text-to-learn/worker/internal/llm"
	"github.com/Sourav108/text-to-learn/worker/internal/llm/prompt"
	"github.com/Sourav108/text-to-learn/worker/internal/llm/schema"
)

// Name is the provider name recorded in usage.
const Name = "groq"

// DefaultBaseURL is Groq's OpenAI-compatible API.
const DefaultBaseURL = "https://api.groq.com/openai/v1"

// DefaultModels is the order models are tried in. Each has its own free-tier
// quota (200,000 tokens a day, 8,000 a minute; verified in the Groq console,
// 2026-11-29). All three support strict structured output. qwen3.8-27b is a
// Groq "preview" model, which Groq says not to use in production: it is a
// fallback here, not the default.
var DefaultModels = []string{"openai/gpt-oss-120b", "qwen/qwen3.8-27b", "openai/gpt-oss-20b"}

// DefaultMaxCompletionTokens bounds one call's output. Groq's own default
// (1,024) is too small for a lesson, and gpt-oss spends part of it on
// reasoning.
const DefaultMaxCompletionTokens = 8192

// Wait times when a 429 gives no retry-after.
const (
	defaultRateLimitWait = 10 * time.Second
	defaultQuotaWait     = time.Hour
)

// Profile is Groq's strict mode (constrained decoding): every property
// required (optional ones nullable), additionalProperties false, unions as
// anyOf. Groq documents only type, properties, required,
// additionalProperties, items, enum, anyOf, description and $ref/$defs for
// strict mode, so everything else (length and count bounds, minimum/maximum,
// pattern, format) is dropped rather than risk a 400 on every call; the
// contract still enforces them, and repair fixes what slips through.
var Profile = schema.Profile{
	Name:       Name,
	Keywords:   map[string]bool{"description": true},
	TypedEnums: true,
	AnyOf:      true,
	Strict:     true,
}

// Config configures the adapter.
type Config struct {
	APIKey  string
	Models  []string
	BaseURL string
	Client  *http.Client
	// MaxCompletionTokens is sent as max_completion_tokens.
	MaxCompletionTokens int
	// ReasoningEffort is sent as reasoning_effort ("low" spends fewer of the
	// per-model token budget on reasoning); empty sends nothing.
	ReasoningEffort string
	// OnCooldown, if set, is called when a model is set aside after a 429,
	// with the reason ("rate_limit" or "quota") and for how long.
	OnCooldown func(model, reason string, d time.Duration)
	// Now is the clock (time.Now if nil).
	Now func() time.Time
	// Limiter paces calls per model (Groq's limits are per model); nil means
	// no pacing. A model with no slot before the deadline is skipped for this
	// call, like one set aside.
	Limiter llm.Limiter
}

type cooldown struct {
	until time.Time
	quota bool
}

// Provider implements llm.Provider for Groq.
type Provider struct {
	cfg     Config
	schemas map[string]map[string]any

	mu        sync.Mutex
	cooldowns map[string]cooldown
}

// DerivedSchemas returns the provider schema for each LLM contract and the
// changes made, for logging at startup and for snapshot tests.
func DerivedSchemas(set *contracts.Set) (map[string]map[string]any, map[string][]schema.Change, error) {
	schemas := map[string]map[string]any{}
	changes := map[string][]schema.Change{}
	for _, name := range []string{contracts.CourseOutline, contracts.LessonContent} {
		raw, err := set.Raw(name)
		if err != nil {
			return nil, nil, err
		}
		derived, ch, err := schema.Derive(raw, Profile)
		if err != nil {
			return nil, nil, fmt.Errorf("deriving %s: %w", name, err)
		}
		schemas[name], changes[name] = derived, ch
	}
	return schemas, changes, nil
}

// New builds the adapter and derives its schemas.
func New(cfg Config, set *contracts.Set) (*Provider, map[string][]schema.Change, error) {
	if cfg.APIKey == "" {
		return nil, nil, errors.New("groq: API key is required")
	}
	if len(cfg.Models) == 0 {
		cfg.Models = DefaultModels
	}
	if cfg.BaseURL == "" {
		cfg.BaseURL = DefaultBaseURL
	}
	if cfg.Client == nil {
		cfg.Client = &http.Client{}
	}
	if cfg.MaxCompletionTokens <= 0 {
		cfg.MaxCompletionTokens = DefaultMaxCompletionTokens
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	schemas, changes, err := DerivedSchemas(set)
	if err != nil {
		return nil, nil, err
	}
	return &Provider{cfg: cfg, schemas: schemas, cooldowns: map[string]cooldown{}}, changes, nil
}

// Name implements llm.Provider.
func (p *Provider) Name() string { return Name }

// GenerateOutline implements llm.Provider.
func (p *Provider) GenerateOutline(ctx context.Context, req llm.OutlineRequest) (llm.Result, error) {
	return p.generate(ctx, llm.PurposeOutline, prompt.Outline(req), contracts.CourseOutline)
}

// GenerateLesson implements llm.Provider.
func (p *Provider) GenerateLesson(ctx context.Context, req llm.LessonRequest) (llm.Result, error) {
	return p.generate(ctx, llm.PurposeLesson, prompt.Lesson(req), contracts.LessonContent)
}

// Repair implements llm.Provider.
func (p *Provider) Repair(ctx context.Context, req llm.RepairRequest) (llm.Result, error) {
	if _, ok := p.schemas[req.Contract]; !ok {
		return llm.Result{}, fmt.Errorf("groq: no schema for contract %q", req.Contract)
	}
	return p.generate(ctx, llm.PurposeRepair, prompt.Repair(req), req.Contract)
}

// generate tries the models in order, skipping those set aside, and moves on
// when one answers 429.
func (p *Provider) generate(ctx context.Context, purpose llm.Purpose, text, contract string) (llm.Result, error) {
	var earlier []llm.Call
	var throttled *llm.Error
	for _, model := range p.cfg.Models {
		if p.coolingDown(model) {
			continue
		}
		if err := waitForSlot(ctx, p.cfg.Limiter, purpose, Name, model); err != nil {
			if e, ok := llm.AsError(err); ok {
				if throttled == nil || e.RetryAfter < throttled.RetryAfter {
					throttled = e
				}
				continue
			}
			return llm.Result{}, err
		}
		res, err := p.call(ctx, purpose, text, contract, model)
		var limited *rateLimited
		if errors.As(err, &limited) {
			p.setAside(model, limited)
			earlier = append(earlier, limited.err.Call)
			continue
		}
		if err != nil {
			if e, ok := llm.AsError(err); ok && len(earlier) > 0 {
				out := *e
				out.Earlier = append(append([]llm.Call{}, earlier...), e.Earlier...)
				return res, &out
			}
			return res, err
		}
		res.Earlier = earlier
		return res, nil
	}
	if throttled != nil && len(earlier) == 0 {
		// No model was set aside by Groq; the limiter has no slot soon enough.
		return llm.Result{}, throttled
	}
	return llm.Result{}, p.allSetAside(purpose, earlier)
}

func (p *Provider) coolingDown(model string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.cfg.Now().Before(p.cooldowns[model].until)
}

func (p *Provider) setAside(model string, r *rateLimited) {
	reason := "rate_limit"
	if r.quota {
		reason = "quota"
	}
	p.mu.Lock()
	p.cooldowns[model] = cooldown{until: p.cfg.Now().Add(r.wait), quota: r.quota}
	p.mu.Unlock()
	if p.cfg.OnCooldown != nil {
		p.cfg.OnCooldown(model, reason, r.wait)
	}
}

// allSetAside is the error when no model can take a call: retryable after the
// soonest model returns, and Quota if every model is out of its daily quota.
func (p *Provider) allSetAside(purpose llm.Purpose, earlier []llm.Call) error {
	p.mu.Lock()
	now := p.cfg.Now()
	var soonest time.Time
	soonestModel, allQuota := "", true
	for _, m := range p.cfg.Models {
		c := p.cooldowns[m]
		if !c.quota {
			allQuota = false
		}
		if soonest.IsZero() || c.until.Before(soonest) {
			soonest, soonestModel = c.until, m
		}
	}
	p.mu.Unlock()

	e := &llm.Error{
		Outcome: llm.OutcomeRateLimited, Retryable: !allQuota, Quota: allQuota,
		RetryAfter: max(soonest.Sub(now), 0),
		Msg: fmt.Sprintf("groq: every model is rate limited or out of quota (%s); the first is back in %s",
			strings.Join(p.cfg.Models, ", "), max(soonest.Sub(now), 0).Round(time.Second)),
	}
	if n := len(earlier); n > 0 {
		e.Call, e.Earlier = earlier[n-1], earlier[:n-1]
	} else {
		// Refused here without a request: recorded with latency 0 and no tokens.
		e.Call = llm.Call{Purpose: purpose, Provider: Name, Model: soonestModel, Outcome: llm.OutcomeRateLimited}
	}
	return e
}

type message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type jsonSchema struct {
	Name   string         `json:"name"`
	Strict bool           `json:"strict"`
	Schema map[string]any `json:"schema"`
}

type responseFormat struct {
	Type       string     `json:"type"`
	JSONSchema jsonSchema `json:"json_schema"`
}

type request struct {
	Model               string         `json:"model"`
	Messages            []message      `json:"messages"`
	ResponseFormat      responseFormat `json:"response_format"`
	MaxCompletionTokens int            `json:"max_completion_tokens"`
	ReasoningEffort     string         `json:"reasoning_effort,omitempty"`
}

type response struct {
	Model   string `json:"model"`
	Choices []struct {
		Message struct {
			Content string `json:"content"`
		} `json:"message"`
		FinishReason string `json:"finish_reason"`
	} `json:"choices"`
	Usage struct {
		PromptTokens     int `json:"prompt_tokens"`
		CompletionTokens int `json:"completion_tokens"`
	} `json:"usage"`
}

type apiError struct {
	Error struct {
		Message string `json:"message"`
		Type    string `json:"type"`
		Code    string `json:"code"`
	} `json:"error"`
}

// rateLimited is a 429 from one model: the adapter sets the model aside and
// tries the next one, so it never leaves this package.
type rateLimited struct {
	err   *llm.Error
	quota bool
	wait  time.Duration
}

func (r *rateLimited) Error() string { return r.err.Error() }

// schemaName is the json_schema name: the contract file's stem, as Groq
// allows only [a-zA-Z0-9_-].
func schemaName(contract string) string {
	stem := contract[strings.LastIndex(contract, "/")+1:]
	return strings.ReplaceAll(strings.TrimSuffix(stem, ".schema.json"), "-", "_")
}

func (p *Provider) call(ctx context.Context, purpose llm.Purpose, text, contract, model string) (llm.Result, error) {
	call := llm.Call{Purpose: purpose, Provider: Name, Model: model}
	body, err := json.Marshal(request{
		Model:    model,
		Messages: []message{{Role: "user", Content: text}},
		ResponseFormat: responseFormat{Type: "json_schema", JSONSchema: jsonSchema{
			Name: schemaName(contract), Strict: true, Schema: p.schemas[contract],
		}},
		MaxCompletionTokens: p.cfg.MaxCompletionTokens,
		ReasoningEffort:     p.cfg.ReasoningEffort,
	})
	if err != nil {
		return llm.Result{}, err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost,
		strings.TrimRight(p.cfg.BaseURL, "/")+"/chat/completions", bytes.NewReader(body))
	if err != nil {
		return llm.Result{}, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Authorization", "Bearer "+p.cfg.APIKey)

	start := time.Now()
	resp, err := p.cfg.Client.Do(httpReq)
	call.LatencyMs = time.Since(start).Milliseconds()
	if err != nil {
		if ctx.Err() != nil {
			return llm.Result{}, ctx.Err()
		}
		return fail(call, llm.OutcomeError, true, "request failed: "+err.Error())
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	call.LatencyMs = time.Since(start).Milliseconds()
	if err != nil {
		return fail(call, llm.OutcomeError, true, "reading response: "+err.Error())
	}

	if resp.StatusCode != http.StatusOK {
		var ae apiError
		_ = json.Unmarshal(data, &ae)
		msg := fmt.Sprintf("HTTP %d (%s): %s", resp.StatusCode, model, ae.Error.Message)
		switch {
		case resp.StatusCode == http.StatusTooManyRequests:
			call.Outcome = llm.OutcomeRateLimited
			quota := isDailyLimit(ae.Error.Message)
			return llm.Result{}, &rateLimited{
				err:   &llm.Error{Outcome: llm.OutcomeRateLimited, Retryable: true, Msg: "groq: " + msg, Call: call},
				quota: quota,
				wait:  retryWait(resp.Header.Get("retry-after"), ae.Error.Message, quota),
			}
		case resp.StatusCode == http.StatusBadRequest && isSchemaFailure(ae):
			// Best-effort mode only; strict mode does not produce it.
			return fail(call, llm.OutcomeInvalidSchema, true, msg)
		case resp.StatusCode >= 500:
			return fail(call, llm.OutcomeError, true, msg)
		default:
			return fail(call, llm.OutcomeError, false, msg)
		}
	}

	var r response
	if err := json.Unmarshal(data, &r); err != nil {
		return fail(call, llm.OutcomeError, true, "unparseable API response: "+err.Error())
	}
	if r.Model != "" {
		call.Model = r.Model
	}
	call.PromptTokens = r.Usage.PromptTokens
	call.CompletionTokens = r.Usage.CompletionTokens
	if len(r.Choices) == 0 {
		return fail(call, llm.OutcomeError, true, "no choices in response")
	}
	c := r.Choices[0]
	if c.FinishReason == "content_filter" {
		return fail(call, llm.OutcomeSafety, false, "response blocked: content_filter")
	}
	// finish_reason "length" means truncated output: returned as is, so the
	// validator reports it and repair can fix it.
	call.Outcome = llm.OutcomeOK
	return llm.Result{Raw: withoutNulls([]byte(c.Message.Content)), Call: call}, nil
}

// waitForSlot asks the limiter for a call slot; a *llm.Busy becomes a
// retryable rate-limit error (nothing was sent).
func waitForSlot(ctx context.Context, l llm.Limiter, purpose llm.Purpose, provider, model string) error {
	if l == nil {
		return nil
	}
	err := l.Wait(ctx, provider, model)
	var busy *llm.Busy
	if errors.As(err, &busy) {
		return llm.Throttled(purpose, busy)
	}
	return err
}

func fail(call llm.Call, outcome llm.Outcome, retryable bool, msg string) (llm.Result, error) {
	call.Outcome = outcome
	return llm.Result{}, &llm.Error{Outcome: outcome, Retryable: retryable, Msg: "groq: " + msg, Call: call}
}

// isDailyLimit tells a daily limit (tokens or requests per day) from a
// per-minute one. Groq does not document its 429 bodies; its messages name
// the limit, e.g. "Rate limit reached for model ... on tokens per day (TPD):
// Limit 200000, Used 199500, Requested 1200. Please try again in 7m12s."
func isDailyLimit(msg string) bool {
	m := strings.ToLower(msg)
	return strings.Contains(m, "per day") || strings.Contains(m, "(tpd)") || strings.Contains(m, "(rpd)")
}

var tryAgainIn = regexp.MustCompile(`(?i)try again in ([0-9][0-9hms.]*)`)

// retryWait is how long to set a model aside: the retry-after header
// (seconds), else the wait named in the message, else a default.
func retryWait(header, msg string, quota bool) time.Duration {
	if secs, err := strconv.ParseFloat(strings.TrimSpace(header), 64); err == nil && secs > 0 {
		return time.Duration(secs * float64(time.Second))
	}
	if m := tryAgainIn.FindStringSubmatch(msg); m != nil {
		if d, err := time.ParseDuration(strings.TrimRight(m[1], ".")); err == nil && d > 0 {
			return d
		}
	}
	if quota {
		return defaultQuotaWait
	}
	return defaultRateLimitWait
}

func isSchemaFailure(ae apiError) bool {
	return ae.Error.Code == "json_validate_failed" ||
		strings.Contains(strings.ToLower(ae.Error.Message), "does not match the expected schema")
}

// withoutNulls removes object members whose value is null. Strict mode makes
// optional properties nullable, and the model may fill them with null; the
// contracts allow no null anywhere (a test checks), so a null always means
// "absent". Output that is not JSON is returned unchanged for the validator.
func withoutNulls(raw []byte) []byte {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil || !hasNull(v) {
		return raw
	}
	out, err := json.Marshal(strip(v))
	if err != nil {
		return raw
	}
	return out
}

func hasNull(v any) bool {
	switch t := v.(type) {
	case nil:
		return true
	case map[string]any:
		for _, x := range t {
			if hasNull(x) {
				return true
			}
		}
	case []any:
		for _, x := range t {
			if hasNull(x) {
				return true
			}
		}
	}
	return false
}

func strip(v any) any {
	switch t := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, x := range t {
			if x != nil {
				out[k] = strip(x)
			}
		}
		return out
	case []any:
		out := make([]any, len(t))
		for i, x := range t {
			out[i] = strip(x)
		}
		return out
	default:
		return v
	}
}
