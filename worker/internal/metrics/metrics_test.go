package metrics

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestCountersAreExposed(t *testing.T) {
	m := New()
	m.Repair("lesson", true)
	m.Repair("lesson", true)
	m.Repair("lesson", false)
	m.Retry("outline", "PROVIDER_ERROR")
	m.DeadLettered("lesson.requested.dlq", "PROVIDER_ERROR")

	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/metrics", nil))
	body := rec.Body.String()
	for _, want := range []string{
		`ttl_worker_repairs_total{kind="lesson",result="succeeded"} 2`,
		`ttl_worker_repairs_total{kind="lesson",result="failed"} 1`,
		`ttl_worker_retries_total{class="PROVIDER_ERROR",kind="outline"} 1`,
		`ttl_worker_dlq_records_total{error_class="PROVIDER_ERROR",topic="lesson.requested.dlq"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %s", want)
		}
	}
}
