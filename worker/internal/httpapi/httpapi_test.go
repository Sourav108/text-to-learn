package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Sourav108/text-to-learn/worker/internal/metrics"
)

func get(h http.Handler, method, path string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequestWithContext(context.Background(), method, path, nil))
	return rec
}

func TestReadyzReportsTheReadinessCheck(t *testing.T) {
	notReady := errors.New("kafka consumer has not joined group ttl-worker")
	h := New(func() error { return notReady }, nil)
	if rec := get(h, http.MethodGet, "/readyz"); rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "not joined") {
		t.Fatalf("not ready: %d %s", rec.Code, rec.Body)
	}
	if rec := get(h, http.MethodGet, "/healthz"); rec.Code != http.StatusOK {
		t.Fatalf("liveness must not depend on readiness: %d", rec.Code)
	}
	notReady = nil
	if rec := get(h, http.MethodGet, "/readyz"); rec.Code != http.StatusOK {
		t.Fatalf("ready: %d %s", rec.Code, rec.Body)
	}
}

func TestServesOnlyTheProbesAndMetrics(t *testing.T) {
	h := New(nil, metrics.New().Handler())
	for _, path := range []string{"/healthz", "/readyz", "/metrics"} {
		if rec := get(h, http.MethodGet, path); rec.Code != http.StatusOK {
			t.Fatalf("%s status %d", path, rec.Code)
		}
	}
	// The whole-course POST /v1/generate was removed with the API's sync mode.
	if rec := get(h, http.MethodPost, "/v1/generate"); rec.Code != http.StatusNotFound {
		t.Fatalf("POST /v1/generate: status %d, want 404", rec.Code)
	}
	if rec := get(h, http.MethodGet, "/metrics"); !strings.Contains(rec.Body.String(), "go_goroutines") {
		t.Fatalf("/metrics body: %.200s", rec.Body)
	}
}
