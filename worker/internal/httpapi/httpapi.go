// Package httpapi serves the worker's HTTP endpoints: /healthz (liveness),
// /readyz (readiness) and /metrics (Prometheus). The worker serves no other
// traffic: all work arrives over Kafka.
package httpapi

import (
	"net/http"

	"github.com/Sourav108/text-to-learn/worker/internal/health"
)

// New returns the worker's handler. ready is the readiness check behind
// /readyz: contracts and provider are checked before the server starts, so
// ready adds what can change at run time (the Kafka consumer having joined
// its group). A nil ready is always ready. metrics serves /metrics; nil
// leaves it out.
func New(ready func() error, metrics http.Handler) http.Handler {
	if ready == nil {
		ready = func() error { return nil }
	}
	mux := http.NewServeMux()
	mux.Handle("/healthz", health.Handler())
	mux.Handle("/readyz", health.Readiness(ready))
	if metrics != nil {
		mux.Handle("GET /metrics", metrics)
	}
	return mux
}
