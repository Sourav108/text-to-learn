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
	if c.Provider != ProviderFake || c.Port != "8081" || c.GenerateTimeout != 120*time.Second {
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
		c.FakeFailureRate != 0.1 || c.FakeInvalidJSONRate != 0.25 {
		t.Fatalf("%+v", c)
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
		"parallel gemini": {"LLM_PROVIDER": "gemini", "GEMINI_API_KEY": "k", "CONSUMER_CONCURRENCY": "4"},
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
