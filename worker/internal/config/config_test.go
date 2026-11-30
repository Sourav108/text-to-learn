package config

import (
	"strings"
	"testing"
	"time"
)

func env(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestDefaultsRunTheFakeProvider(t *testing.T) {
	c, err := Load(env(nil))
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Providers) != 1 || c.Providers[0] != ProviderFake || c.Port != "8081" || c.GenerateTimeout != 120*time.Second {
		t.Fatalf("%+v", c)
	}
	// PLAN.md: at most 3 attempts with 2s/4s/8s backoff.
	if c.MaxAttempts != 3 || c.RetryBaseDelay != 2*time.Second || c.RetryMaxDelay != 8*time.Second {
		t.Fatalf("retry defaults %d %v %v", c.MaxAttempts, c.RetryBaseDelay, c.RetryMaxDelay)
	}
}

func TestReadsRetrySettings(t *testing.T) {
	c, err := Load(env(map[string]string{"MAX_ATTEMPTS": "5", "RETRY_BASE_DELAY": "100ms", "RETRY_MAX_DELAY": "1s"}))
	if err != nil {
		t.Fatal(err)
	}
	if c.MaxAttempts != 5 || c.RetryBaseDelay != 100*time.Millisecond || c.RetryMaxDelay != time.Second {
		t.Fatalf("%+v", c)
	}
}

func TestReadsFakeTuning(t *testing.T) {
	c, err := Load(env(map[string]string{
		"FAKE_SEED": "42", "FAKE_LATENCY": "50ms", "FAKE_LATENCY_JITTER": "10ms",
		"FAKE_FAILURE_RATE": "0.1", "FAKE_INVALID_JSON_RATE": "0.25",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if c.FakeSeed != 42 || c.FakeLatency != 50*time.Millisecond || c.FakeJitter != 10*time.Millisecond ||
		c.FakeFailureRates[0] != 0.1 || c.FakeInvalidJSONRates[0] != 0.25 {
		t.Fatalf("%+v", c)
	}
}

func TestReadsAFailoverChainWithPerFakeRates(t *testing.T) {
	c, err := Load(env(map[string]string{
		"LLM_PROVIDERS": "fake, fake", "FAKE_FAILURE_RATE": "1,0", "FAKE_INVALID_JSON_RATE": "0.3",
		"BREAKER_FAILURES": "3", "BREAKER_OPEN_FOR": "5s",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(c.Providers, ",") != "fake,fake" || c.RealProvider() || c.ConsumerConcurrency != DefaultFakeConsumerConcurrency {
		t.Fatalf("%+v", c)
	}
	if f, i := c.FakeRates(0); f != 1 || i != 0.3 {
		t.Fatalf("primary fake rates %v %v", f, i)
	}
	if f, i := c.FakeRates(1); f != 0 || i != 0.3 {
		t.Fatalf("secondary fake rates %v %v (a single value applies to every fake)", f, i)
	}
	if c.BreakerFailures != 3 || c.BreakerOpenFor != 5*time.Second {
		t.Fatalf("breaker %d %v", c.BreakerFailures, c.BreakerOpenFor)
	}
}

func TestTheRateLimiterLiftsTheOneRecordAtATimeRule(t *testing.T) {
	c, err := Load(env(map[string]string{"LLM_PROVIDERS": "gemini,groq", "GEMINI_API_KEY": "g", "GROQ_API_KEY": "q", "REDIS_ADDR": "redis:6379"}))
	if err != nil {
		t.Fatal(err)
	}
	if c.ConsumerConcurrency != DefaultRealConsumerConcurrency || c.GeminiRPM != 15 || c.GroqRPM != 30 || c.FakeRPM != 0 {
		t.Fatalf("%+v", c)
	}
	c, err = Load(env(map[string]string{"LLM_PROVIDER": "gemini", "GEMINI_API_KEY": "g", "REDIS_ADDR": "r:6379", "CONSUMER_CONCURRENCY": "12", "GEMINI_RPM": "10"}))
	if err != nil || c.ConsumerConcurrency != 12 || c.GeminiRPM != 10 {
		t.Fatalf("%+v %v", c, err)
	}
}

func TestGeminiThenGroqIsTheRealChain(t *testing.T) {
	c, err := Load(env(map[string]string{"LLM_PROVIDERS": "gemini,groq", "GEMINI_API_KEY": "g", "GROQ_API_KEY": "q"}))
	if err != nil {
		t.Fatal(err)
	}
	if !c.RealProvider() || c.ConsumerConcurrency != 1 {
		t.Fatalf("%+v", c)
	}
	if strings.Join(c.GroqModels, ",") != "openai/gpt-oss-120b,qwen/qwen3.8-27b,openai/gpt-oss-20b" ||
		c.GroqMaxCompletionTokens != 8192 || c.GroqReasoningEffort != "low" || c.BreakerFailures != 5 || c.BreakerOpenFor != 30*time.Second {
		t.Fatalf("defaults %+v", c)
	}
}

func TestGeminiModelDefaultsToFlashLiteAndCanBeOverridden(t *testing.T) {
	c, err := Load(env(map[string]string{"LLM_PROVIDER": "gemini", "GEMINI_API_KEY": "k"}))
	if err != nil {
		t.Fatal(err)
	}
	if c.GeminiModel != DefaultGeminiModel || DefaultGeminiModel != "gemini-flash-lite-latest" {
		t.Fatalf("default model %q", c.GeminiModel)
	}
	c, err = Load(env(map[string]string{"LLM_PROVIDER": "gemini", "GEMINI_API_KEY": "k", "GEMINI_MODEL": "gemini-pinned-001"}))
	if err != nil {
		t.Fatal(err)
	}
	if c.GeminiModel != "gemini-pinned-001" {
		t.Fatalf("override ignored: %q", c.GeminiModel)
	}
}

func TestRejectsInvalidSettings(t *testing.T) {
	cases := map[string]map[string]string{
		"gemini without key":   {"LLM_PROVIDER": "gemini", "GEMINI_MODEL": "m"},
		"unknown provider":     {"LLM_PROVIDER": "openai"},
		"rate above one":       {"FAKE_FAILURE_RATE": "1.5"},
		"rate not a number":    {"FAKE_INVALID_JSON_RATE": "lots"},
		"bad duration":         {"FAKE_LATENCY": "fast"},
		"zero timeout":         {"GENERATE_TIMEOUT": "0s"},
		"too much concurrency": {"CONSUMER_CONCURRENCY": "65"},
		"negative seed":        {"FAKE_SEED": "-1"},
		"no brokers":           {"KAFKA_BROKERS": " , "},
		"zero consumers":       {"CONSUMER_CONCURRENCY": "0"},
		"zero attempts":        {"MAX_ATTEMPTS": "0"},
		"too many attempts":    {"MAX_ATTEMPTS": "11"},
		"max below base delay": {"RETRY_BASE_DELAY": "10s", "RETRY_MAX_DELAY": "1s"},
		// Real providers process one record at a time until the rate limiter (M3).
		"parallel gemini":             {"LLM_PROVIDER": "gemini", "GEMINI_API_KEY": "k", "CONSUMER_CONCURRENCY": "4"},
		"parallel groq behind a fake": {"LLM_PROVIDERS": "fake,groq", "GROQ_API_KEY": "k", "CONSUMER_CONCURRENCY": "4"},
		"groq without key":            {"LLM_PROVIDERS": "gemini,groq", "GEMINI_API_KEY": "k"},
		"gemini twice":                {"LLM_PROVIDERS": "gemini,gemini", "GEMINI_API_KEY": "k"},
		"unknown in chain":            {"LLM_PROVIDERS": "gemini,openai", "GEMINI_API_KEY": "k"},
		"one rate of two above one":   {"FAKE_FAILURE_RATE": "0.1,1.5"},
		"zero breaker failures":       {"BREAKER_FAILURES": "0"},
		"negative rpm":                {"GEMINI_RPM": "-1"},
		"too much with the limiter":   {"LLM_PROVIDER": "gemini", "GEMINI_API_KEY": "k", "REDIS_ADDR": "r:6379", "CONSUMER_CONCURRENCY": "65"},
		"zero breaker open time":      {"BREAKER_OPEN_FOR": "0s"},
	}
	for name, vars := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := Load(env(vars)); err == nil {
				t.Fatal("accepted")
			}
		})
	}
}

func TestGeminiConfigDoesNotLeakTheKeyInErrors(t *testing.T) {
	_, err := Load(env(map[string]string{"LLM_PROVIDER": "gemini", "GEMINI_API_KEY": "secret-key", "CONSUMER_CONCURRENCY": "0"}))
	if err == nil || strings.Contains(err.Error(), "secret-key") {
		t.Fatalf("err = %v", err)
	}
}

func TestKafkaDefaults(t *testing.T) {
	c, err := Load(env(nil))
	if err != nil {
		t.Fatal(err)
	}
	if len(c.KafkaBrokers) != 1 || c.KafkaBrokers[0] != "localhost:9092" || c.KafkaGroup != "ttl-worker" {
		t.Fatalf("kafka defaults: %+v", c)
	}
	if c.ConsumerConcurrency != DefaultFakeConsumerConcurrency {
		t.Fatalf("fake provider concurrency %d", c.ConsumerConcurrency)
	}
	c, err = Load(env(map[string]string{"KAFKA_BROKERS": "a:9092, b:9092"}))
	if err != nil {
		t.Fatal(err)
	}
	if len(c.KafkaBrokers) != 2 || c.KafkaBrokers[1] != "b:9092" {
		t.Fatalf("%+v", c)
	}
}

func TestRealProvidersProcessOneRecordAtATime(t *testing.T) {
	c, err := Load(env(map[string]string{"LLM_PROVIDER": "gemini", "GEMINI_API_KEY": "k"}))
	if err != nil {
		t.Fatal(err)
	}
	if c.ConsumerConcurrency != 1 {
		t.Fatalf("gemini concurrency %d, want 1", c.ConsumerConcurrency)
	}
}
