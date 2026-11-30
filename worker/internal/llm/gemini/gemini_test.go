package gemini

import (
	"context"
	"encoding/json"
	"flag"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Sourav108/text-to-learn/worker/internal/contracts"
	"github.com/Sourav108/text-to-learn/worker/internal/llm"
)

var update = flag.Bool("update", false, "rewrite golden files in testdata/")

const contractsDir = "../../../../contracts"

func set(t *testing.T) *contracts.Set {
	t.Helper()
	s, err := contracts.Load(contractsDir)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// TestDerivedSchemaSnapshots pins exactly what Gemini is sent for each
// contract and what was loosened. Regenerate with: go test ./internal/llm/gemini -update
func TestDerivedSchemaSnapshots(t *testing.T) {
	schemas, changes, err := DerivedSchemas(set(t))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{contracts.CourseOutline, contracts.LessonContent} {
		stem := strings.TrimSuffix(filepath.Base(name), ".schema.json")
		js, err := json.MarshalIndent(schemas[name], "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		var lines []string
		for _, c := range changes[name] {
			lines = append(lines, c.String())
		}
		golden(t, "derived."+stem+".schema.json", append(js, '\n'))
		golden(t, "derived."+stem+".changes.txt", []byte(strings.Join(lines, "\n")+"\n"))
	}
}

func golden(t *testing.T, file string, got []byte) {
	t.Helper()
	path := filepath.Join("testdata", file)
	if *update {
		if err := os.WriteFile(path, got, 0o600); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(path) //nolint:gosec // fixed testdata path
	if err != nil {
		t.Fatalf("%v (run with -update to create)", err)
	}
	if string(want) != string(got) {
		t.Errorf("%s is out of date; run: go test ./internal/llm/gemini -update\n--- got ---\n%s", file, got)
	}
}

func TestDerivedSchemasContainNothingGeminiRejects(t *testing.T) {
	schemas, _, err := DerivedSchemas(set(t))
	if err != nil {
		t.Fatal(err)
	}
	for name, s := range schemas {
		js, _ := json.Marshal(s)
		walk(s, func(node map[string]any) {
			if _, hasEnum := node["enum"]; hasEnum && node["type"] == nil {
				t.Errorf("%s: enum without a type: %v", name, node)
			}
		})
		for _, banned := range []string{`"$schema"`, `"$id"`, `"oneOf"`, `"const"`, `"additionalProperties"`, `"if"`, `"type":"object"`, `"type":"string"`} {
			if strings.Contains(string(js), banned) {
				t.Errorf("%s: derived schema still contains %s", name, banned)
			}
		}
	}
}

type capture struct {
	path, key string
	body      map[string]any
}

func server(t *testing.T, status int, reply string, got *capture) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got.path = r.URL.Path
		got.key = r.Header.Get("x-goog-api-key")
		data, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(data, &got.body)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(reply))
	}))
	t.Cleanup(srv.Close)
	return srv
}

func provider(t *testing.T, url string) *Provider {
	t.Helper()
	p, _, err := New(Config{APIKey: "test-key", Model: "gemini-test", BaseURL: url}, set(t))
	if err != nil {
		t.Fatal(err)
	}
	return p
}

const okReply = `{"candidates":[{"content":{"parts":[{"text":"{\"title\":"},{"text":"\"x\"}"}]},"finishReason":"STOP"}],
	"usageMetadata":{"promptTokenCount":111,"candidatesTokenCount":222}}`

func TestSendsStructuredOutputRequestAndParsesTheResponse(t *testing.T) {
	var got capture
	srv := server(t, 200, okReply, &got)
	p := provider(t, srv.URL)

	res, err := p.GenerateLesson(context.Background(), llm.LessonRequest{LessonTitle: "Consumer groups"})
	if err != nil {
		t.Fatal(err)
	}
	if got.path != "/v1beta/models/gemini-test:generateContent" || got.key != "test-key" {
		t.Fatalf("path %q key %q", got.path, got.key)
	}
	cfg := got.body["generationConfig"].(map[string]any)
	if cfg["responseMimeType"] != "application/json" {
		t.Fatalf("mime %v", cfg["responseMimeType"])
	}
	rs := cfg["responseSchema"].(map[string]any)
	if rs["type"] != "OBJECT" || rs["propertyOrdering"] == nil {
		t.Fatalf("responseSchema not the derived lesson schema: %v", rs)
	}
	text := got.body["contents"].([]any)[0].(map[string]any)["parts"].([]any)[0].(map[string]any)["text"].(string)
	if !strings.Contains(text, `"Consumer groups"`) {
		t.Fatalf("prompt missing lesson title: %s", text)
	}
	if string(res.Raw) != `{"title":"x"}` {
		t.Fatalf("raw %s", res.Raw)
	}
	c := res.Call
	if c.Provider != "gemini" || c.Model != "gemini-test" || c.Purpose != llm.PurposeLesson ||
		c.PromptTokens != 111 || c.CompletionTokens != 222 || c.Outcome != llm.OutcomeOK {
		t.Fatalf("call %+v", c)
	}
}

func TestRecordsTheConcreteModelVersionBehindAnAlias(t *testing.T) {
	reply := `{"candidates":[{"content":{"parts":[{"text":"{}"}]},"finishReason":"STOP"}],
		"usageMetadata":{"promptTokenCount":1,"candidatesTokenCount":2},"modelVersion":"gemini-x-flash-lite-002"}`
	srv := server(t, 200, reply, &capture{})
	res, err := provider(t, srv.URL).GenerateLesson(context.Background(), llm.LessonRequest{LessonTitle: "t"})
	if err != nil {
		t.Fatal(err)
	}
	if res.Call.Model != "gemini-x-flash-lite-002" {
		t.Fatalf("model %q, want the response's modelVersion", res.Call.Model)
	}
}

func TestMapsFailures(t *testing.T) {
	cases := []struct {
		name      string
		status    int
		reply     string
		outcome   llm.Outcome
		retryable bool
	}{
		{"rate limited", 429, `{"error":{"code":429,"message":"quota","status":"RESOURCE_EXHAUSTED"}}`, llm.OutcomeRateLimited, true},
		{"server error", 503, `{"error":{"code":503,"message":"overloaded","status":"UNAVAILABLE"}}`, llm.OutcomeError, true},
		{"bad request", 400, `{"error":{"code":400,"message":"bad schema","status":"INVALID_ARGUMENT"}}`, llm.OutcomeError, false},
		{"prompt blocked", 200, `{"promptFeedback":{"blockReason":"SAFETY"}}`, llm.OutcomeSafety, false},
		{"response blocked", 200, `{"candidates":[{"content":{"parts":[]},"finishReason":"SAFETY"}]}`, llm.OutcomeSafety, false},
		{"no candidates", 200, `{"candidates":[]}`, llm.OutcomeError, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var got capture
			p := provider(t, server(t, tc.status, tc.reply, &got).URL)
			_, err := p.GenerateOutline(context.Background(), llm.OutlineRequest{Topic: "x"})
			e, ok := llm.AsError(err)
			if !ok {
				t.Fatalf("want *llm.Error, got %v", err)
			}
			if e.Outcome != tc.outcome || e.Retryable != tc.retryable || e.Call.Outcome != tc.outcome {
				t.Fatalf("got %+v", e)
			}
			if strings.Contains(e.Msg, "test-key") {
				t.Fatal("API key leaked into the error message")
			}
		})
	}
}

func TestADailyQuotaIsAQuotaErrorUntilMidnightPacific(t *testing.T) {
	daily := `{"error":{"code":429,"message":"You exceeded your current quota","status":"RESOURCE_EXHAUSTED",
		"details":[{"@type":"type.googleapis.com/google.rpc.QuotaFailure","violations":[
			{"quotaMetric":"generativelanguage.googleapis.com/generate_content_free_tier_requests",
			 "quotaId":"GenerateRequestsPerDayPerProjectPerModel-FreeTier"}]},
			{"@type":"type.googleapis.com/google.rpc.RetryInfo","retryDelay":"34s"}]}}`
	perMinute := strings.Replace(daily, "PerDay", "PerMinute", 1)

	// 2026-11-30 20:00 UTC is 12:00 Pacific (PST, UTC-8): 12h to the reset.
	now := time.Date(2026, 11, 30, 20, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		reply      string
		quota      bool
		retryAfter time.Duration
	}{{daily, true, 12 * time.Hour}, {perMinute, false, 34 * time.Second}} {
		srv := server(t, 429, tc.reply, &capture{})
		p, _, err := New(Config{APIKey: "k", Model: "m", BaseURL: srv.URL, Now: func() time.Time { return now }}, set(t))
		if err != nil {
			t.Fatal(err)
		}
		_, err = p.GenerateLesson(context.Background(), llm.LessonRequest{LessonTitle: "t"})
		e, ok := llm.AsError(err)
		if !ok || e.Quota != tc.quota || e.Retryable == tc.quota || e.RetryAfter != tc.retryAfter ||
			e.Outcome != llm.OutcomeRateLimited {
			t.Fatalf("got %+v, want quota %v retryAfter %v", err, tc.quota, tc.retryAfter)
		}
	}
}

type busy struct{ wait time.Duration }

func (b busy) Wait(_ context.Context, provider, model string) error {
	return &llm.Busy{Provider: provider, Model: model, Wait: b.wait}
}

func TestNoLimiterSlotIsARetryableRateLimitWithoutARequest(t *testing.T) {
	var got capture
	srv := server(t, 200, okReply, &got)
	p, _, err := New(Config{APIKey: "k", Model: "m", BaseURL: srv.URL, Limiter: busy{3 * time.Second}}, set(t))
	if err != nil {
		t.Fatal(err)
	}
	_, err = p.GenerateLesson(context.Background(), llm.LessonRequest{LessonTitle: "t"})
	e, ok := llm.AsError(err)
	if !ok || e.Outcome != llm.OutcomeRateLimited || !e.Retryable || e.RetryAfter != 3*time.Second ||
		e.Call.Provider != "gemini" || e.Call.Model != "m" || e.Call.LatencyMs != 0 {
		t.Fatalf("got %+v", err)
	}
	if got.path != "" {
		t.Fatalf("a request was sent to %s", got.path)
	}
}

func TestRepairUsesTheContractsDerivedSchema(t *testing.T) {
	var got capture
	p := provider(t, server(t, 200, okReply, &got).URL)
	if _, err := p.Repair(context.Background(), llm.RepairRequest{Contract: contracts.CourseOutline, Original: []byte(`{}`), Problems: []string{"/modules: missing"}}); err != nil {
		t.Fatal(err)
	}
	rs := got.body["generationConfig"].(map[string]any)["responseSchema"].(map[string]any)
	if _, ok := rs["properties"].(map[string]any)["modules"]; !ok {
		t.Fatal("repair did not send the outline schema")
	}
	if _, err := p.Repair(context.Background(), llm.RepairRequest{Contract: "nope"}); err == nil {
		t.Fatal("unknown contract accepted")
	}
}

func TestNewRequiresKeyAndModel(t *testing.T) {
	if _, _, err := New(Config{Model: "m"}, set(t)); err == nil {
		t.Fatal("missing key accepted")
	}
	if _, _, err := New(Config{APIKey: "k"}, set(t)); err == nil {
		t.Fatal("missing model accepted")
	}
}

func walk(v any, visit func(map[string]any)) {
	switch x := v.(type) {
	case map[string]any:
		visit(x)
		for _, child := range x {
			walk(child, visit)
		}
	case []any:
		for _, child := range x {
			walk(child, visit)
		}
	}
}
