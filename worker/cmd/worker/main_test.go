package main

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"

	"github.com/Sourav108/text-to-learn/worker/internal/config"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// cluster is an in-process Kafka with the worker's topics.
func cluster(t *testing.T) string {
	t.Helper()
	c, err := kfake.NewCluster(kfake.NumBrokers(1),
		kfake.SeedTopics(3, "course.requested", "course.outlined"),
		kfake.SeedTopics(12, "lesson.requested"),
		kfake.SeedTopics(6, "lesson.completed"),
		kfake.SeedTopics(1, "course.requested.dlq", "lesson.requested.dlq"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c.ListenAddrs()[0]
}

func testConfig(t *testing.T, vars map[string]string) config.Config {
	t.Helper()
	base := map[string]string{"CONTRACTS_DIR": "../../../contracts", "FAKE_LATENCY": "0s", "KAFKA_BROKERS": "127.0.0.1:1"}
	for k, v := range vars {
		base[k] = v
	}
	cfg, err := config.Load(func(k string) string { return base[k] })
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func awaitReady(t *testing.T, url string) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if probe(t.Context(), url) == nil {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("%s never became ready", url)
}

func status(t *testing.T, method, url string, body []byte) int {
	t.Helper()
	req, _ := http.NewRequestWithContext(t.Context(), method, url, bytes.NewReader(body))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	return resp.StatusCode
}

// TestRunsJoinsTheGroupAndShutsDown starts the real worker against an
// in-process Kafka: /readyz turns 200 once the consumer joins its group, and
// cancelling the context shuts everything down cleanly.
func TestRunsJoinsTheGroupAndShutsDown(t *testing.T) {
	cfg := testConfig(t, map[string]string{"KAFKA_BROKERS": cluster(t)})
	a, err := build(cfg, quiet)
	if err != nil {
		t.Fatal(err)
	}
	defer a.consumer.Close()
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx, ln, a, quiet) }()

	base := "http://" + ln.Addr().String()
	awaitReady(t, base+"/readyz")

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run returned %v, want nil", err)
		}
	case <-time.After(shutdownTimeout + time.Second):
		t.Fatal("run did not return after context cancel")
	}
	if err := probe(t.Context(), base+"/healthz"); err == nil {
		t.Fatal("probe succeeded after shutdown")
	}
}

// TestNotReadyWithoutKafka: with no broker the worker is alive but not
// ready, and serves nothing but the probes.
func TestNotReadyWithoutKafka(t *testing.T) {
	cfg := testConfig(t, nil)
	a, err := build(cfg, quiet)
	if err != nil {
		t.Fatal(err)
	}
	defer a.consumer.Close()
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx, ln, a, quiet) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()

	base := "http://" + ln.Addr().String()
	awaitReady(t, base+"/healthz")
	if code := status(t, http.MethodGet, base+"/readyz", nil); code != http.StatusServiceUnavailable {
		t.Fatalf("readyz without Kafka: %d, want 503", code)
	}
	if code := status(t, http.MethodPost, base+"/v1/generate", []byte(`{}`)); code != http.StatusNotFound {
		t.Fatalf("POST /v1/generate: %d, want 404 (removed with the API's sync mode)", code)
	}
}

func TestBuildFailsFastWithoutContracts(t *testing.T) {
	cfg := testConfig(t, map[string]string{"CONTRACTS_DIR": t.TempDir()})
	if _, err := build(cfg, quiet); err == nil {
		t.Fatal("build succeeded without contracts")
	}
}

func TestBuildWiresGeminiWithoutCallingIt(t *testing.T) {
	cfg := testConfig(t, map[string]string{"LLM_PROVIDER": "gemini", "GEMINI_API_KEY": "k", "GEMINI_MODEL": "m"})
	a, err := build(cfg, quiet)
	if err != nil {
		t.Fatal(err)
	}
	a.consumer.Close()
}

func TestBuildWiresGeminiThenGroqWithoutCallingThem(t *testing.T) {
	cfg := testConfig(t, map[string]string{"LLM_PROVIDERS": "gemini,groq", "GEMINI_API_KEY": "k", "GROQ_API_KEY": "q"})
	a, err := build(cfg, quiet)
	if err != nil {
		t.Fatal(err)
	}
	a.consumer.Close()
}
