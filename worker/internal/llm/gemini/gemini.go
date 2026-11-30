// Package gemini is the Google Gemini adapter (AI Studio API, structured output).
//
// The response schema sent to Gemini is derived at startup from
// contracts/llm via schema.Derive with Profile; nothing is hand-maintained.
// Gemini's output is still validated against the full contract by the caller.
package gemini

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
	_ "time/tzdata" // America/Los_Angeles for the daily quota reset, in any image

	"github.com/Sourav108/text-to-learn/worker/internal/contracts"
	"github.com/Sourav108/text-to-learn/worker/internal/llm"
	"github.com/Sourav108/text-to-learn/worker/internal/llm/prompt"
	"github.com/Sourav108/text-to-learn/worker/internal/llm/schema"
)

// Name is the provider name recorded in usage.
const Name = "gemini"

// DefaultBaseURL is the Gemini API (Google AI Studio keys).
const DefaultBaseURL = "https://generativelanguage.googleapis.com"

// Profile is what Gemini's responseSchema (an OpenAPI 3.0 Schema subset)
// accepts: uppercase type names, typed string-only enums, anyOf for unions,
// and propertyOrdering. additionalProperties, const, oneOf and if/then are not
// accepted and are rewritten or dropped by schema.Derive.
var Profile = schema.Profile{
	Name: Name,
	Keywords: map[string]bool{
		"description": true, "format": true, "nullable": true,
		"minItems": true, "maxItems": true,
		"minLength": true, "maxLength": true, "pattern": true,
		"minimum": true, "maximum": true,
	},
	UppercaseTypes:   true,
	EnumStringsOnly:  true,
	TypedEnums:       true,
	AnyOf:            true,
	PropertyOrdering: true,
}

// Config configures the adapter.
type Config struct {
	APIKey  string
	Model   string
	BaseURL string
	Client  *http.Client
	// Now is the clock (time.Now if nil).
	Now func() time.Time
	// Limiter paces calls (per model) to stay inside the RPM limit; nil
	// means no pacing.
	Limiter llm.Limiter
}

func (c Config) now() time.Time {
	if c.Now == nil {
		return time.Now()
	}
	return c.Now()
}

// Provider implements llm.Provider for Gemini.
type Provider struct {
	cfg     Config
	schemas map[string]map[string]any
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
	if cfg.APIKey == "" || cfg.Model == "" {
		return nil, nil, errors.New("gemini: API key and model are required")
	}
	if cfg.BaseURL == "" {
		cfg.BaseURL = DefaultBaseURL
	}
	if cfg.Client == nil {
		cfg.Client = &http.Client{}
	}
	schemas, changes, err := DerivedSchemas(set)
	if err != nil {
		return nil, nil, err
	}
	return &Provider{cfg: cfg, schemas: schemas}, changes, nil
}

// Name implements llm.Provider.
func (p *Provider) Name() string { return Name }

// GenerateOutline implements llm.Provider.
func (p *Provider) GenerateOutline(ctx context.Context, req llm.OutlineRequest) (llm.Result, error) {
	return p.generate(ctx, llm.PurposeOutline, prompt.Outline(req), p.schemas[contracts.CourseOutline])
}

// GenerateLesson implements llm.Provider.
func (p *Provider) GenerateLesson(ctx context.Context, req llm.LessonRequest) (llm.Result, error) {
	return p.generate(ctx, llm.PurposeLesson, prompt.Lesson(req), p.schemas[contracts.LessonContent])
}

// Repair implements llm.Provider.
func (p *Provider) Repair(ctx context.Context, req llm.RepairRequest) (llm.Result, error) {
	s, ok := p.schemas[req.Contract]
	if !ok {
		return llm.Result{}, fmt.Errorf("gemini: no schema for contract %q", req.Contract)
	}
	return p.generate(ctx, llm.PurposeRepair, prompt.Repair(req), s)
}

type part struct {
	Text string `json:"text"`
}

type content struct {
	Role  string `json:"role,omitempty"`
	Parts []part `json:"parts"`
}

type generationConfig struct {
	ResponseMimeType string         `json:"responseMimeType"`
	ResponseSchema   map[string]any `json:"responseSchema"`
}

type request struct {
	Contents         []content        `json:"contents"`
	GenerationConfig generationConfig `json:"generationConfig"`
}

type response struct {
	Candidates []struct {
		Content      content `json:"content"`
		FinishReason string  `json:"finishReason"`
	} `json:"candidates"`
	PromptFeedback struct {
		BlockReason string `json:"blockReason"`
	} `json:"promptFeedback"`
	UsageMetadata struct {
		PromptTokenCount     int `json:"promptTokenCount"`
		CandidatesTokenCount int `json:"candidatesTokenCount"`
	} `json:"usageMetadata"`
	// ModelVersion is the concrete model that answered, e.g. when Model is a
	// "-latest" alias.
	ModelVersion string `json:"modelVersion"`
}

type apiError struct {
	Error struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
		Status  string `json:"status"`
		Details []struct {
			Type       string `json:"@type"`
			Violations []struct {
				QuotaID string `json:"quotaId"`
			} `json:"violations"`
			RetryDelay string `json:"retryDelay"`
		} `json:"details"`
	} `json:"error"`
}

// quotaReset is where Gemini's daily quotas reset: midnight Pacific time
// (PLAN.md's assumption; verify on the AI Studio rate limit page).
var quotaReset = mustLoad("America/Los_Angeles")

func mustLoad(name string) *time.Location {
	loc, err := time.LoadLocation(name)
	if err != nil {
		panic(err)
	}
	return loc
}

// rateLimit reads a 429: whether a daily quota is used up (a QuotaFailure
// violation on a PerDay quota), and how long to wait: until the next
// midnight Pacific for a daily quota, else the RetryInfo delay.
func rateLimit(ae apiError, now time.Time) (daily bool, wait time.Duration) {
	for _, d := range ae.Error.Details {
		for _, v := range d.Violations {
			if strings.Contains(v.QuotaID, "PerDay") {
				daily = true
			}
		}
		if d.RetryDelay != "" {
			if w, err := time.ParseDuration(d.RetryDelay); err == nil {
				wait = w
			}
		}
	}
	if daily {
		local := now.In(quotaReset)
		midnight := time.Date(local.Year(), local.Month(), local.Day()+1, 0, 0, 0, 0, quotaReset)
		wait = midnight.Sub(now)
	}
	return daily, wait
}

var safetyFinish = map[string]bool{"SAFETY": true, "PROHIBITED_CONTENT": true, "BLOCKLIST": true, "SPII": true}

func (p *Provider) generate(ctx context.Context, purpose llm.Purpose, text string, responseSchema map[string]any) (llm.Result, error) {
	if err := waitForSlot(ctx, p.cfg.Limiter, purpose, Name, p.cfg.Model); err != nil {
		return llm.Result{}, err
	}
	call := llm.Call{Purpose: purpose, Provider: Name, Model: p.cfg.Model}
	body, err := json.Marshal(request{
		Contents:         []content{{Role: "user", Parts: []part{{Text: text}}}},
		GenerationConfig: generationConfig{ResponseMimeType: "application/json", ResponseSchema: responseSchema},
	})
	if err != nil {
		return llm.Result{}, err
	}
	url := fmt.Sprintf("%s/v1beta/models/%s:generateContent", strings.TrimRight(p.cfg.BaseURL, "/"), p.cfg.Model)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return llm.Result{}, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("x-goog-api-key", p.cfg.APIKey)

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
		msg := fmt.Sprintf("HTTP %d %s: %s", resp.StatusCode, ae.Error.Status, ae.Error.Message)
		switch {
		case resp.StatusCode == http.StatusTooManyRequests:
			daily, wait := rateLimit(ae, p.cfg.now())
			call.Outcome = llm.OutcomeRateLimited
			return llm.Result{}, &llm.Error{
				Outcome: llm.OutcomeRateLimited, Retryable: !daily, Quota: daily, RetryAfter: wait,
				Msg: "gemini: " + msg, Call: call,
			}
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
	if r.ModelVersion != "" {
		call.Model = r.ModelVersion
	}
	call.PromptTokens = r.UsageMetadata.PromptTokenCount
	call.CompletionTokens = r.UsageMetadata.CandidatesTokenCount
	if r.PromptFeedback.BlockReason != "" {
		return fail(call, llm.OutcomeSafety, false, "prompt blocked: "+r.PromptFeedback.BlockReason)
	}
	if len(r.Candidates) == 0 {
		return fail(call, llm.OutcomeError, true, "no candidates in response")
	}
	c := r.Candidates[0]
	if safetyFinish[c.FinishReason] {
		return fail(call, llm.OutcomeSafety, false, "response blocked: "+c.FinishReason)
	}
	var out strings.Builder
	for _, pt := range c.Content.Parts {
		out.WriteString(pt.Text)
	}
	call.Outcome = llm.OutcomeOK
	return llm.Result{Raw: []byte(out.String()), Call: call}, nil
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
	return llm.Result{}, &llm.Error{Outcome: outcome, Retryable: retryable, Msg: "gemini: " + msg, Call: call}
}
