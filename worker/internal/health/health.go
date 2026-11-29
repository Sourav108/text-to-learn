// Package health serves the worker's liveness and readiness endpoints.
package health

import (
	"encoding/json"
	"net/http"
)

// Readiness answers 200 {"status":"UP"} while check returns nil, and 503
// {"status":"DOWN","reason":...} otherwise. GET and HEAD only.
func Readiness(check func() error) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if err := check(); err != nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			if r.Method == http.MethodGet {
				_ = json.NewEncoder(w).Encode(map[string]string{"status": "DOWN", "reason": err.Error()})
			}
			return
		}
		Handler().ServeHTTP(w, r)
	})
}

// Handler answers GET and HEAD with 200 and {"status":"UP"}.
func Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(`{"status":"UP"}`))
		}
	})
}
