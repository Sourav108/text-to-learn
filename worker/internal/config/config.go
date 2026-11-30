// Package config reads the worker's settings from environment variables and
// fails fast on anything invalid.
package config

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Providers the worker can run with.
const (
	ProviderFake   = "fake"
	ProviderGemini = "gemini"
	ProviderGroq   = "groq"
)

// DefaultGroqModels is the order Groq's models are tried in (each has its own
// daily token quota). The Groq adapter holds the same list.
const DefaultGroqModels = "openai/gpt-oss-120b,qwen/qwen3.8-27b,openai/gpt-oss-20b"

// DefaultGeminiModel is Google's moving alias for the current Flash-Lite
// model. On the free tier Flash-Lite has the most headroom (about 15 RPM and
// 500 requests/day, versus about 5 RPM and 20/day for Flash; Pro has no free
// tier). Those figures change: verify on the AI Studio rate limit page.
// Set GEMINI_MODEL to pin a version; responses record the concrete
// modelVersion either way.
const DefaultGeminiModel = "gemini-flash-lite-latest"

// DefaultFakeConsumerConcurrency is how many partitions the worker processes
// at once with the fake provider: one per lesson.requested partition.
const DefaultFakeConsumerConcurrency = 12

// DefaultRealConsumerConcurrency is the default with a real provider and the
// rate limiter: calls wait for their slot, so more partitions in flight only
// lengthen each task's wait (4 at 15 RPM: at most ~16 s), within its
// GENERATE_TIMEOUT.
const DefaultRealConsumerConcurrency = 4

// Config is the worker's configuration.
type Config struct {
	Port         string
	ContractsDir string
	// Providers is the failover chain, primary first (LLM_PROVIDERS, or the
	// single LLM_PROVIDER). "fake" may repeat, for failover tests.
	Providers       []string
	GenerateTimeout time.Duration

	// KafkaBrokers are the seed brokers; KafkaGroup is the consumer group.
	KafkaBrokers []string
	KafkaGroup   string
	// ConsumerConcurrency is how many partitions are processed at once
	// (records within a partition are always processed in order). With a
	// real provider and no REDIS_ADDR (no rate limiter) it must be 1: one
	// record at a time is what keeps a course under the free-tier RPM then.
	ConsumerConcurrency int

	// RedisAddr enables the global per-provider rate limiter (empty: none).
	RedisAddr string
	// GeminiRPM, GroqRPM and FakeRPM are requests per minute per model for
	// the limiter; 0 means not paced.
	GeminiRPM int
	GroqRPM   int
	FakeRPM   int
	// WorkerVersion is reported in DLQ headers.
	WorkerVersion string

	// MaxAttempts bounds one task's attempts (each a generate call plus at
	// most one repair); retries wait RetryBaseDelay, doubling up to
	// RetryMaxDelay, with full jitter. GENERATE_TIMEOUT bounds them all.
	MaxAttempts    int
	RetryBaseDelay time.Duration
	RetryMaxDelay  time.Duration

	// BreakerFailures consecutive failures open a provider's circuit breaker
	// for BreakerOpenFor, then one probe call decides.
	BreakerFailures int
	BreakerOpenFor  time.Duration

	FakeSeed    uint64
	FakeLatency time.Duration
	FakeJitter  time.Duration
	// FakeFailureRates and FakeInvalidJSONRates hold one rate per fake in the
	// chain, in order (a single value applies to every fake): "1,0" is an
	// outage of the primary fake with a healthy secondary.
	FakeFailureRates     []float64
	FakeInvalidJSONRates []float64

	GeminiAPIKey  string
	GeminiModel   string
	GeminiBaseURL string

	GroqAPIKey              string
	GroqModels              []string
	GroqBaseURL             string
	GroqMaxCompletionTokens int
	GroqReasoningEffort     string
}

// FakeRates are the failure and invalid-JSON rates of the n-th fake (0-based).
func (c Config) FakeRates(n int) (failure, invalidJSON float64) {
	return pick(c.FakeFailureRates, n), pick(c.FakeInvalidJSONRates, n)
}

func pick(rates []float64, n int) float64 {
	if len(rates) == 0 {
		return 0
	}
	return rates[min(n, len(rates)-1)]
}

// RealProvider reports whether the chain calls a real (rate-limited) API.
func (c Config) RealProvider() bool {
	for _, p := range c.Providers {
		if p != ProviderFake {
			return true
		}
	}
	return false
}

// Load reads the configuration through getenv (os.Getenv in production).
func Load(getenv func(string) string) (Config, error) {
	r := reader{getenv: getenv}
	c := Config{
		Port:            r.str("PORT", "8081"),
		ContractsDir:    r.str("CONTRACTS_DIR", "../contracts"),
		Providers:       r.list("LLM_PROVIDERS", r.str("LLM_PROVIDER", ProviderFake)),
		GenerateTimeout: r.duration("GENERATE_TIMEOUT", 120*time.Second),

		KafkaBrokers:  r.list("KAFKA_BROKERS", "localhost:9092"),
		KafkaGroup:    r.str("KAFKA_GROUP", "ttl-worker"),
		WorkerVersion: r.str("WORKER_VERSION", "dev"),

		RedisAddr: r.str("REDIS_ADDR", ""),
		GeminiRPM: r.integer("GEMINI_RPM", 15),
		GroqRPM:   r.integer("GROQ_RPM", 30),
		FakeRPM:   r.integer("FAKE_RPM", 0),

		MaxAttempts:    r.integer("MAX_ATTEMPTS", 3),
		RetryBaseDelay: r.duration("RETRY_BASE_DELAY", 2*time.Second),
		RetryMaxDelay:  r.duration("RETRY_MAX_DELAY", 8*time.Second),

		BreakerFailures: r.integer("BREAKER_FAILURES", 5),
		BreakerOpenFor:  r.duration("BREAKER_OPEN_FOR", 30*time.Second),

		FakeSeed:             uint64(r.integer("FAKE_SEED", 1)), //nolint:gosec // validated non-negative below
		FakeLatency:          r.duration("FAKE_LATENCY", 200*time.Millisecond),
		FakeJitter:           r.duration("FAKE_LATENCY_JITTER", 0),
		FakeFailureRates:     r.rates("FAKE_FAILURE_RATE"),
		FakeInvalidJSONRates: r.rates("FAKE_INVALID_JSON_RATE"),

		GeminiAPIKey:  r.str("GEMINI_API_KEY", ""),
		GeminiModel:   r.str("GEMINI_MODEL", DefaultGeminiModel),
		GeminiBaseURL: r.str("GEMINI_BASE_URL", "https://generativelanguage.googleapis.com"),

		GroqAPIKey:              r.str("GROQ_API_KEY", ""),
		GroqModels:              r.list("GROQ_MODELS", DefaultGroqModels),
		GroqBaseURL:             r.str("GROQ_BASE_URL", "https://api.groq.com/openai/v1"),
		GroqMaxCompletionTokens: r.integer("GROQ_MAX_COMPLETION_TOKENS", 8192),
		GroqReasoningEffort:     r.str("GROQ_REASONING_EFFORT", "low"),
	}
	if r.integer("FAKE_SEED", 1) < 0 {
		r.errs = append(r.errs, errors.New("FAKE_SEED must be >= 0"))
	}
	if c.GenerateTimeout <= 0 {
		r.errs = append(r.errs, errors.New("GENERATE_TIMEOUT must be positive"))
	}
	if c.FakeLatency < 0 || c.FakeJitter < 0 {
		r.errs = append(r.errs, errors.New("FAKE_LATENCY and FAKE_LATENCY_JITTER must be >= 0"))
	}
	if c.MaxAttempts < 1 || c.MaxAttempts > 10 {
		r.errs = append(r.errs, errors.New("MAX_ATTEMPTS must be between 1 and 10"))
	}
	if c.RetryBaseDelay < 0 || c.RetryMaxDelay < c.RetryBaseDelay {
		r.errs = append(r.errs, errors.New("RETRY_BASE_DELAY must be >= 0 and RETRY_MAX_DELAY >= RETRY_BASE_DELAY"))
	}
	if c.BreakerFailures < 1 || c.BreakerOpenFor <= 0 {
		r.errs = append(r.errs, errors.New("BREAKER_FAILURES must be >= 1 and BREAKER_OPEN_FOR positive"))
	}
	if c.GroqMaxCompletionTokens < 1 {
		r.errs = append(r.errs, errors.New("GROQ_MAX_COMPLETION_TOKENS must be positive"))
	}
	if len(c.KafkaBrokers) == 0 {
		r.errs = append(r.errs, errors.New("KAFKA_BROKERS must list at least one broker"))
	}
	if c.GeminiRPM < 0 || c.GroqRPM < 0 || c.FakeRPM < 0 {
		r.errs = append(r.errs, errors.New("GEMINI_RPM, GROQ_RPM and FAKE_RPM must be >= 0"))
	}
	switch {
	case !c.RealProvider():
		c.ConsumerConcurrency = r.integer("CONSUMER_CONCURRENCY", DefaultFakeConsumerConcurrency)
	case c.RedisAddr != "":
		c.ConsumerConcurrency = r.integer("CONSUMER_CONCURRENCY", DefaultRealConsumerConcurrency)
	default:
		c.ConsumerConcurrency = r.integer("CONSUMER_CONCURRENCY", 1)
		if c.ConsumerConcurrency != 1 {
			r.errs = append(r.errs, fmt.Errorf("CONSUMER_CONCURRENCY must be 1 with a real provider (%s) "+
				"and no REDIS_ADDR: without the rate limiter, one record at a time is what stays under the RPM",
				strings.Join(c.Providers, ",")))
		}
	}
	if c.ConsumerConcurrency < 1 || c.ConsumerConcurrency > 64 {
		r.errs = append(r.errs, errors.New("CONSUMER_CONCURRENCY must be between 1 and 64"))
	}
	seen := map[string]bool{}
	for _, p := range c.Providers {
		switch p {
		case ProviderFake:
		case ProviderGemini:
			if c.GeminiAPIKey == "" {
				r.errs = append(r.errs, errors.New("provider gemini needs GEMINI_API_KEY"))
			}
		case ProviderGroq:
			if c.GroqAPIKey == "" {
				r.errs = append(r.errs, errors.New("provider groq needs GROQ_API_KEY"))
			}
			if len(c.GroqModels) == 0 {
				r.errs = append(r.errs, errors.New("GROQ_MODELS must list at least one model"))
			}
		default:
			r.errs = append(r.errs, fmt.Errorf("providers must be %q, %q or %q, got %q", ProviderFake, ProviderGemini, ProviderGroq, p))
		}
		if seen[p] && p != ProviderFake {
			r.errs = append(r.errs, fmt.Errorf("provider %q is listed twice in LLM_PROVIDERS", p))
		}
		seen[p] = true
	}
	return c, errors.Join(r.errs...)
}

type reader struct {
	getenv func(string) string
	errs   []error
}

func (r *reader) str(key, def string) string {
	if v := r.getenv(key); v != "" {
		return v
	}
	return def
}

func (r *reader) list(key, def string) []string {
	var out []string
	for _, v := range strings.Split(r.str(key, def), ",") {
		if v = strings.TrimSpace(v); v != "" {
			out = append(out, v)
		}
	}
	return out
}

func (r *reader) duration(key string, def time.Duration) time.Duration {
	v := r.getenv(key)
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		r.errs = append(r.errs, fmt.Errorf("%s: %w", key, err))
	}
	return d
}

func (r *reader) integer(key string, def int) int {
	v := r.getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		r.errs = append(r.errs, fmt.Errorf("%s: %w", key, err))
	}
	return n
}

// rates reads a comma-separated list of rates in [0,1] (empty: none).
func (r *reader) rates(key string) []float64 {
	var out []float64
	for _, v := range r.list(key, "") {
		f, err := strconv.ParseFloat(v, 64)
		if err != nil || f < 0 || f > 1 {
			r.errs = append(r.errs, fmt.Errorf("%s must be numbers between 0 and 1, got %q", key, v))
		}
		out = append(out, f)
	}
	return out
}
