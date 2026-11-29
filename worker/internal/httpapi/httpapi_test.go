package httpapi

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Sourav108/text-to-learn/worker/internal/contracts"
	"github.com/Sourav108/text-to-learn/worker/internal/generate"
	"github.com/Sourav108/text-to-learn/worker/internal/llm/fake"
)

func set(t *testing.T) *contracts.Set {
	t.Helper()
	s, err := contracts.Load("../../../contracts")
	if err != nil {
		t.Fatal(err)
	}
	return s
}

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

func handler(t *testing.T, gen Generator, timeout time.Duration) http.Handler {
	t.Helper()
	return New(Options{Generator: gen, Contracts: set(t), Timeout: timeout, Log: quiet})
}

func validRequest(t *testing.T) []byte {
	t.Helper()
	b, err := os.ReadFile("../../../contracts/examples/http/generate-request.valid.json")
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func post(h http.Handler, body []byte) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/generate", bytes.NewReader(body))
	h.ServeHTTP(rec, req)
	return rec
}

func TestGenerateReturnsAContractValidCourse(t *testing.T) {
	s := set(t)
	h := handler(t, generate.New(fake.New(fake.Config{Seed: 9}), s, 4), time.Minute)

	rec := post(h, validRequest(t))

	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	if err := s.Validate(contracts.GenerateResponse, rec.Body.Bytes()); err != nil {
		t.Fatalf("response violates contract: %v", err)
	}
}

func TestFailuresUseTheErrorContractAndStatusMapping(t *testing.T) {
	s := set(t)
	cases := []struct {
		name   string
		cfg    fake.Config
		status int
		class  string
	}{
		{"provider outage", fake.Config{Seed: 1, FailureRate: 1}, http.StatusBadGateway, "PROVIDER_ERROR"},
		{"invalid JSON", fake.Config{Seed: 1, InvalidJSONRate: 1}, http.StatusBadGateway, "INVALID_SYNTAX"},
		{"timeout", fake.Config{Seed: 1, Latency: time.Second}, http.StatusGatewayTimeout, "TIMEOUT"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := handler(t, generate.New(fake.New(tc.cfg), s, 4), 50*time.Millisecond)
			rec := post(h, validRequest(t))
			if rec.Code != tc.status || !strings.Contains(rec.Body.String(), `"class":"`+tc.class+`"`) {
				t.Fatalf("status %d body %s", rec.Code, rec.Body)
			}
			if err := s.Validate(contracts.GenerateError, rec.Body.Bytes()); err != nil {
				t.Fatalf("error body violates contract: %v", err)
			}
		})
	}
}

func TestRejectsRequestsThatViolateTheRequestContract(t *testing.T) {
	s := set(t)
	h := handler(t, generate.New(fake.New(fake.Config{}), s, 1), time.Second)
	for _, body := range []string{`{}`, `not json`, `{"topic":"x","topicNorm":"x","promptVersion":0,"constraints":{"modules":{"min":3,"max":6},"lessonsPerModule":{"min":3,"max":5}}}`, strings.Repeat("x", 70<<10)} {
		rec := post(h, []byte(body))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("%.40q: status %d", body, rec.Code)
		}
		if err := s.Validate(contracts.GenerateError, rec.Body.Bytes()); err != nil {
			t.Fatalf("error body violates contract: %v", err)
		}
	}
}

func TestOnlyPostIsAllowedAndProbesAreUp(t *testing.T) {
	h := handler(t, generate.New(fake.New(fake.Config{}), set(t), 1), time.Second)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/v1/generate", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("GET status %d", rec.Code)
	}
	for _, path := range []string{"/healthz", "/readyz"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequestWithContext(context.Background(), http.MethodGet, path, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("%s status %d", path, rec.Code)
		}
	}
}

func TestGenerateIsNotServedUnlessEnabled(t *testing.T) {
	h := New(Options{Contracts: set(t), Timeout: time.Second, Log: quiet})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/generate",
		bytes.NewReader(validRequest(t))))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("POST /v1/generate without the dev flag: status %d, want 404", rec.Code)
	}
}

func TestReadyzReportsTheReadinessCheck(t *testing.T) {
	notReady := errors.New("kafka consumer has not joined group ttl-worker")
	h := New(Options{Ready: func() error { return notReady }, Contracts: set(t), Log: quiet})
	get := func(path string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequestWithContext(context.Background(), http.MethodGet, path, nil))
		return rec
	}
	if rec := get("/readyz"); rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "not joined") {
		t.Fatalf("not ready: %d %s", rec.Code, rec.Body)
	}
	if rec := get("/healthz"); rec.Code != http.StatusOK {
		t.Fatalf("liveness must not depend on readiness: %d", rec.Code)
	}
	notReady = nil
	if rec := get("/readyz"); rec.Code != http.StatusOK {
		t.Fatalf("ready: %d %s", rec.Code, rec.Body)
	}
}

func TestStatusMapping(t *testing.T) {
	want := map[string]int{
		"RATE_LIMITED": 503, "TIMEOUT": 504, "INTERNAL": 500,
		"PROVIDER_ERROR": 502, "SAFETY": 502, "INVALID_SYNTAX": 502, "INVALID_SCHEMA": 502, "INVALID_SEMANTIC": 502,
	}
	for class, code := range want {
		if got := status(class); got != code {
			t.Errorf("%s: %d, want %d", class, got, code)
		}
	}
}
