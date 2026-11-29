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
)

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

// Config is the worker's configuration.
type Config struct {
	Port            string
	ContractsDir    string
	Provider        string
	GenerateTimeout time.Duration

	// KafkaBrokers are the seed brokers; KafkaGroup is the consumer group.
	KafkaBrokers []string
	KafkaGroup   string
	// ConsumerConcurrency is how many partitions are processed at once
	// (records within a partition are always processed in order). Real
	// providers are limited to 1 until the global rate limiter (Milestone 3):
	// one record at a time keeps a course under the free-tier RPM.
	ConsumerConcurrency int
	// WorkerVersion is reported in DLQ headers.
	WorkerVersion string

	// DevGenerateEndpoint serves POST /v1/generate, a whole-course provider
	// smoke test for development. Off by default; the API never calls it.
	DevGenerateEndpoint bool
	// LessonConcurrency bounds parallel lesson calls in POST /v1/generate.
	LessonConcurrency int

	FakeSeed            uint64
	FakeLatency         time.Duration
	FakeJitter          time.Duration
	FakeFailureRate     float64
	FakeInvalidJSONRate float64

	GeminiAPIKey  string
	GeminiModel   string
	GeminiBaseURL string
}

// WriteTimeout is the HTTP server write timeout: long enough for a whole
// synchronous generation plus encoding the response.
func (c Config) WriteTimeout() time.Duration {
	return c.GenerateTimeout + 15*time.Second
}

// Load reads the configuration through getenv (os.Getenv in production).
func Load(getenv func(string) string) (Config, error) {
	r := reader{getenv: getenv}
	c := Config{
		Port:              r.str("PORT", "8081"),
		ContractsDir:      r.str("CONTRACTS_DIR", "../contracts"),
		Provider:          r.str("LLM_PROVIDER", ProviderFake),
		GenerateTimeout:   r.duration("GENERATE_TIMEOUT", 120*time.Second),
		LessonConcurrency: r.integer("LESSON_CONCURRENCY", 4),

		KafkaBrokers:        r.list("KAFKA_BROKERS", "localhost:9092"),
		KafkaGroup:          r.str("KAFKA_GROUP", "ttl-worker"),
		WorkerVersion:       r.str("WORKER_VERSION", "dev"),
		DevGenerateEndpoint: r.boolean("DEV_GENERATE_ENDPOINT"),

		FakeSeed:            uint64(r.integer("FAKE_SEED", 1)), //nolint:gosec // validated non-negative below
		FakeLatency:         r.duration("FAKE_LATENCY", 200*time.Millisecond),
		FakeJitter:          r.duration("FAKE_LATENCY_JITTER", 0),
		FakeFailureRate:     r.rate("FAKE_FAILURE_RATE"),
		FakeInvalidJSONRate: r.rate("FAKE_INVALID_JSON_RATE"),

		GeminiAPIKey:  r.str("GEMINI_API_KEY", ""),
		GeminiModel:   r.str("GEMINI_MODEL", DefaultGeminiModel),
		GeminiBaseURL: r.str("GEMINI_BASE_URL", "https://generativelanguage.googleapis.com"),
	}
	if r.integer("FAKE_SEED", 1) < 0 {
		r.errs = append(r.errs, errors.New("FAKE_SEED must be >= 0"))
	}
	if c.GenerateTimeout <= 0 {
		r.errs = append(r.errs, errors.New("GENERATE_TIMEOUT must be positive"))
	}
	if c.LessonConcurrency < 1 || c.LessonConcurrency > 12 {
		r.errs = append(r.errs, errors.New("LESSON_CONCURRENCY must be between 1 and 12"))
	}
	if c.FakeLatency < 0 || c.FakeJitter < 0 {
		r.errs = append(r.errs, errors.New("FAKE_LATENCY and FAKE_LATENCY_JITTER must be >= 0"))
	}
	if len(c.KafkaBrokers) == 0 {
		r.errs = append(r.errs, errors.New("KAFKA_BROKERS must list at least one broker"))
	}
	if c.Provider == ProviderFake {
		c.ConsumerConcurrency = r.integer("CONSUMER_CONCURRENCY", DefaultFakeConsumerConcurrency)
		if c.ConsumerConcurrency < 1 || c.ConsumerConcurrency > 64 {
			r.errs = append(r.errs, errors.New("CONSUMER_CONCURRENCY must be between 1 and 64"))
		}
	} else {
		c.ConsumerConcurrency = r.integer("CONSUMER_CONCURRENCY", 1)
		if c.ConsumerConcurrency != 1 {
			r.errs = append(r.errs, fmt.Errorf("CONSUMER_CONCURRENCY must be 1 with LLM_PROVIDER=%s: "+
				"real providers process one record at a time until the rate limiter lands (Milestone 3)", c.Provider))
		}
	}
	switch c.Provider {
	case ProviderFake:
	case ProviderGemini:
		if c.GeminiAPIKey == "" {
			r.errs = append(r.errs, errors.New("LLM_PROVIDER=gemini needs GEMINI_API_KEY"))
		}
	default:
		r.errs = append(r.errs, fmt.Errorf("LLM_PROVIDER must be %q or %q, got %q", ProviderFake, ProviderGemini, c.Provider))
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

func (r *reader) boolean(key string) bool {
	v := r.getenv(key)
	if v == "" {
		return false
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		r.errs = append(r.errs, fmt.Errorf("%s must be true or false, got %q", key, v))
	}
	return b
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

func (r *reader) rate(key string) float64 {
	v := r.getenv(key)
	if v == "" {
		return 0
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil || f < 0 || f > 1 {
		r.errs = append(r.errs, fmt.Errorf("%s must be a number between 0 and 1, got %q", key, v))
	}
	return f
}
