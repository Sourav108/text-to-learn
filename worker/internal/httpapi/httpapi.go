// Package httpapi serves the worker's HTTP endpoints: /healthz, /readyz and,
// only when enabled for development, POST /v1/generate (a whole-course
// provider smoke test; the API does not call it from Milestone 2 on).
package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/Sourav108/text-to-learn/worker/internal/contracts"
	"github.com/Sourav108/text-to-learn/worker/internal/generate"
	"github.com/Sourav108/text-to-learn/worker/internal/health"
	"github.com/Sourav108/text-to-learn/worker/internal/llm"
)

const maxRequestBytes = 64 << 10

// Generator produces a course.
type Generator interface {
	Generate(ctx context.Context, req generate.Request) (*generate.Response, error)
}

type errorBody struct {
	Error struct {
		Class   string `json:"class"`
		Message string `json:"message"`
	} `json:"error"`
	Usage generate.Usage `json:"usage"`
}

// Options configure the handler.
type Options struct {
	// Ready is the readiness check behind /readyz. Contracts and provider are
	// checked before the server starts; Ready adds what can change at run
	// time (the Kafka consumer having joined its group).
	Ready func() error
	// Generator, when non-nil, enables the dev-only POST /v1/generate.
	Generator Generator
	Contracts *contracts.Set
	Timeout   time.Duration
	Log       *slog.Logger
}

// New returns the worker's handler.
func New(o Options) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/healthz", health.Handler())
	ready := o.Ready
	if ready == nil {
		ready = func() error { return nil }
	}
	mux.Handle("/readyz", health.Readiness(ready))
	if o.Generator != nil {
		mux.Handle("POST /v1/generate", generateHandler(o.Generator, o.Contracts, o.Timeout, o.Log))
	}
	return mux
}

func generateHandler(gen Generator, set *contracts.Set, timeout time.Duration, log *slog.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(io.LimitReader(r.Body, maxRequestBytes+1))
		if err != nil || len(body) > maxRequestBytes {
			writeError(w, http.StatusBadRequest, "INVALID_REQUEST", "request body unreadable or larger than 64 KiB", generate.Usage{})
			return
		}
		if err := set.Validate(contracts.GenerateRequest, body); err != nil {
			writeError(w, http.StatusBadRequest, "INVALID_REQUEST", err.Error(), generate.Usage{})
			return
		}
		var req generate.Request
		if err := json.Unmarshal(body, &req); err != nil {
			writeError(w, http.StatusBadRequest, "INVALID_REQUEST", err.Error(), generate.Usage{})
			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		start := time.Now()
		resp, err := gen.Generate(ctx, req)
		if err != nil {
			var f *generate.Failure
			if !errors.As(err, &f) {
				f = &generate.Failure{Class: generate.ClassInternal, Msg: err.Error()}
			}
			log.Warn("generation failed", "topicNorm", req.TopicNorm, "class", f.Class, "error", f.Msg,
				"calls", len(f.Usage.Calls), "elapsed", time.Since(start))
			writeError(w, status(f.Class), f.Class, f.Msg, f.Usage)
			return
		}
		log.Info("generation succeeded", "topicNorm", req.TopicNorm, "calls", len(resp.Usage.Calls), "elapsed", time.Since(start))
		writeJSON(w, http.StatusOK, resp)
	})
}

// status maps an error class to an HTTP status. Model and provider problems
// are 502 (the worker's upstream failed); rate limits 503; timeouts 504.
func status(class string) int {
	switch class {
	case generate.ClassRateLimited:
		return http.StatusServiceUnavailable
	case generate.ClassTimeout:
		return http.StatusGatewayTimeout
	case generate.ClassInternal:
		return http.StatusInternalServerError
	default:
		return http.StatusBadGateway
	}
}

func writeError(w http.ResponseWriter, code int, class, msg string, usage generate.Usage) {
	if len(msg) > 2000 {
		msg = msg[:2000]
	}
	var b errorBody
	b.Error.Class, b.Error.Message = class, msg
	b.Usage = usage
	if b.Usage.Calls == nil {
		b.Usage.Calls = []llm.Call{}
	}
	writeJSON(w, code, b)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
