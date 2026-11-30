// Command worker is the Text-to-Learn generation worker.
//
// It is a Kafka consumer group member (see internal/consumer): it consumes
// course.requested and lesson.requested, generates the outline or the lesson
// with the configured LLM provider (fake or Gemini), retrying and repairing
// as configured, and publishes course.outlined or lesson.completed (and, for
// a task that still failed, a copy on its DLQ). Over HTTP it serves only
// /healthz, /readyz (ready once it has joined its consumer group) and
// /metrics.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Sourav108/text-to-learn/worker/internal/config"
	"github.com/Sourav108/text-to-learn/worker/internal/consumer"
	"github.com/Sourav108/text-to-learn/worker/internal/contracts"
	"github.com/Sourav108/text-to-learn/worker/internal/generate"
	"github.com/Sourav108/text-to-learn/worker/internal/httpapi"
	"github.com/Sourav108/text-to-learn/worker/internal/llm"
	"github.com/Sourav108/text-to-learn/worker/internal/llm/fake"
	"github.com/Sourav108/text-to-learn/worker/internal/llm/gemini"
	"github.com/Sourav108/text-to-learn/worker/internal/metrics"
)

const (
	shutdownTimeout = 10 * time.Second
	// writeTimeout covers the probe responses, the only HTTP traffic.
	writeTimeout = 10 * time.Second
)

func main() {
	healthcheck := flag.Bool("healthcheck", false, "probe the local /readyz endpoint and exit 0 if ready (for container healthchecks, which gate dependent services)")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	cfg, err := config.Load(os.Getenv)
	if *healthcheck {
		port := cfg.Port
		if port == "" {
			port = "8081"
		}
		if err := probe(context.Background(), "http://127.0.0.1:"+port+"/readyz"); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	if err != nil {
		logger.Error("invalid configuration", "err", err)
		os.Exit(1)
	}

	a, err := build(cfg, logger)
	if err != nil {
		logger.Error("startup failed", "err", err)
		os.Exit(1)
	}
	defer a.consumer.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", ":"+cfg.Port)
	if err != nil {
		logger.Error("listen failed", "err", err)
		os.Exit(1)
	}
	if err := run(ctx, ln, a, logger); err != nil {
		logger.Error("worker stopped with error", "err", err)
		os.Exit(1)
	}
}

// app is the wired worker: its HTTP handler and its consumer.
type app struct {
	handler  http.Handler
	consumer *consumer.Consumer
}

// build loads the contracts and the provider, failing fast on either, and
// creates the consumer (which connects to Kafka in the background).
func build(cfg config.Config, logger *slog.Logger) (*app, error) {
	set, err := contracts.Load(cfg.ContractsDir)
	if err != nil {
		return nil, err
	}
	var provider llm.Provider
	switch cfg.Provider {
	case config.ProviderGemini:
		g, changes, err := gemini.New(gemini.Config{
			APIKey: cfg.GeminiAPIKey, Model: cfg.GeminiModel, BaseURL: cfg.GeminiBaseURL,
			Client: &http.Client{Timeout: cfg.GenerateTimeout},
		}, set)
		if err != nil {
			return nil, err
		}
		for contract, list := range changes {
			for _, c := range list {
				logger.Info("provider schema differs from contract", "provider", gemini.Name, "contract", contract,
					"path", c.Path, "keyword", c.Keyword, "action", c.Action, "detail", c.Detail)
			}
		}
		provider = g
	default:
		provider = fake.New(fake.Config{
			Seed: cfg.FakeSeed, Latency: cfg.FakeLatency, Jitter: cfg.FakeJitter,
			FailureRate: cfg.FakeFailureRate, InvalidJSONRate: cfg.FakeInvalidJSONRate,
		})
	}
	m := metrics.New()
	retry := generate.RetryPolicy{MaxAttempts: cfg.MaxAttempts, BaseDelay: cfg.RetryBaseDelay, MaxDelay: cfg.RetryMaxDelay}
	gen := generate.New(provider, set, generate.WithRetry(retry), generate.WithMetrics(m))
	c, err := consumer.New(consumer.Config{
		Brokers: cfg.KafkaBrokers, Group: cfg.KafkaGroup, Concurrency: cfg.ConsumerConcurrency,
		TaskTimeout: cfg.GenerateTimeout, Provider: provider.Name(), WorkerVersion: cfg.WorkerVersion,
		Metrics: m,
	}, set, gen, logger)
	if err != nil {
		return nil, err
	}
	logger.Info("worker configured", "provider", provider.Name(), "contracts", cfg.ContractsDir,
		"brokers", cfg.KafkaBrokers, "group", cfg.KafkaGroup, "consumerConcurrency", cfg.ConsumerConcurrency,
		"generateTimeout", cfg.GenerateTimeout, "maxAttempts", retry.MaxAttempts,
		"retryBaseDelay", retry.BaseDelay, "retryMaxDelay", retry.MaxDelay)
	return &app{handler: httpapi.New(c.Ready, m.Handler()), consumer: c}, nil
}

// run serves HTTP on ln and runs the consumer until ctx is cancelled (or the
// consumer fails), then shuts both down gracefully.
func run(ctx context.Context, ln net.Listener, a *app, logger *slog.Logger) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	consumerErr := make(chan error, 1)
	go func() {
		err := a.consumer.Run(ctx)
		if err != nil {
			logger.Error("consumer stopped", "err", err)
		}
		consumerErr <- err
		cancel()
	}()

	srv := &http.Server{
		Handler:           a.handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       60 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("worker listening", "addr", ln.Addr().String())
		errCh <- srv.Serve(ln)
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
	}

	logger.Info("shutting down")
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancelShutdown()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("shutdown: %w", err)
	}
	if err := <-errCh; err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	// The consumer finishes the record in hand (bounded by GENERATE_TIMEOUT).
	return <-consumerErr
}

func probe(ctx context.Context, url string) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return fmt.Errorf("healthcheck: %w", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("healthcheck: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("healthcheck: status %d", resp.StatusCode)
	}
	return nil
}
