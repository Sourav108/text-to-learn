package groq

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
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

// TestDerivedSchemaSnapshots pins exactly what Groq is sent for each contract
// and what was loosened. Regenerate with: go test ./internal/llm/groq -update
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
		if err := os.MkdirAll("testdata", 0o750); err != nil {
			t.Fatal(err)
		}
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
		t.Errorf("%s is out of date; run: go test ./internal/llm/groq -update\n--- got ---\n%s", file, got)
	}
}

// Strict mode's rules (Groq docs): every object closed and listing all its
// properties as required, and nothing outside the documented keywords.
func TestDerivedSchemasMeetStrictMode(t *testing.T) {
	schemas, _, err := DerivedSchemas(set(t))
	if err != nil {
		t.Fatal(err)
	}
	allowed := map[string]bool{
		"type": true, "properties": true, "required": true, "additionalProperties": true,
		"items": true, "enum": true, "anyOf": true, "description": true,
	}
	for name, s := range schemas {
		var visit func(node map[string]any, path string)
		visit = func(node map[string]any, path string) {
			for k := range node {
				if !allowed[k] {
					t.Errorf("%s %s: keyword %q is outside Groq's documented strict-mode set", name, path, k)
				}
			}
			if props, ok := node["properties"].(map[string]any); ok {
				if node["additionalProperties"] != false {
					t.Errorf("%s %s: object without additionalProperties:false", name, path)
				}
				var names, required []string
				for p, child := range props {
					names = append(names, p)
					visit(child.(map[string]any), path+"/properties/"+p)
				}
				req, _ := node["required"].([]any)
				for _, r := range req {
					required = append(required, r.(string))
				}
				sort.Strings(names)
				sort.Strings(required)
				if strings.Join(names, ",") != strings.Join(required, ",") {
					t.Errorf("%s %s: required %v, want every property %v", name, path, required, names)
				}
			}
			if items, ok := node["items"].(map[string]any); ok {
				visit(items, path+"/items")
			}
			if branches, ok := node["anyOf"].([]any); ok {
				for i, b := range branches {
					visit(b.(map[string]any), fmt.Sprintf("%s/anyOf/%d", path, i))
				}
			}
		}
		visit(s, "")
	}
}

// withoutNulls is exact only while no contract allows null: then a null in
// Groq's output can only be a nullable stand-in for an absent optional field.
func TestContractsAllowNoNull(t *testing.T) {
	s := set(t)
	for _, name := range []string{contracts.CourseOutline, contracts.LessonContent} {
		raw, err := s.Raw(name)
		if err != nil {
			t.Fatal(err)
		}
		js, _ := json.Marshal(raw)
		if strings.Contains(string(js), `"null"`) || strings.Contains(string(js), `null`) {
			t.Fatalf("%s mentions null: withoutNulls would now drop values the contract allows; "+
				"strip only properties that strict mode made nullable", name)
		}
	}
}

type exchange struct {
	status int
	header map[string]string
	reply  string
}

type fakeAPI struct {
	t       *testing.T
	mu      sync.Mutex
	replies map[string][]exchange // by model, consumed in order; the last repeats
	bodies  []map[string]any
	auth    []string
}

func (f *fakeAPI) handler(w http.ResponseWriter, r *http.Request) {
	data, _ := io.ReadAll(r.Body)
	var body map[string]any
	_ = json.Unmarshal(data, &body)
	f.mu.Lock()
	f.bodies = append(f.bodies, body)
	f.auth = append(f.auth, r.Header.Get("Authorization"))
	model, _ := body["model"].(string)
	queue := f.replies[model]
	if len(queue) == 0 {
		f.mu.Unlock()
		f.t.Errorf("unexpected call for model %q", model)
		w.WriteHeader(500)
		return
	}
	ex := queue[0]
	if len(queue) > 1 {
		f.replies[model] = queue[1:]
	}
	f.mu.Unlock()
	if r.URL.Path != "/openai/v1/chat/completions" {
		f.t.Errorf("path %q", r.URL.Path)
	}
	for k, v := range ex.header {
		w.Header().Set(k, v)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(ex.status)
	_, _ = w.Write([]byte(ex.reply))
}

func (f *fakeAPI) models() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, b := range f.bodies {
		out = append(out, b["model"].(string))
	}
	return out
}

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

var models = []string{"m-a", "m-b", "m-c"}

type cooled struct {
	model, reason string
	d             time.Duration
}

func newProvider(t *testing.T, replies map[string][]exchange) (*Provider, *fakeAPI, *clock, *[]cooled) {
	t.Helper()
	api := &fakeAPI{t: t, replies: replies}
	srv := httptest.NewServer(http.HandlerFunc(api.handler))
	t.Cleanup(srv.Close)
	c := &clock{t: time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)}
	var mu sync.Mutex
	var got []cooled
	p, _, err := New(Config{
		APIKey: "test-key", Models: models, BaseURL: srv.URL + "/openai/v1", ReasoningEffort: "low",
		MaxCompletionTokens: 3000, Now: c.now,
		OnCooldown: func(model, reason string, d time.Duration) {
			mu.Lock()
			defer mu.Unlock()
			got = append(got, cooled{model, reason, d})
		},
	}, set(t))
	if err != nil {
		t.Fatal(err)
	}
	return p, api, c, &got
}

func ok(content, model string) exchange {
	js, _ := json.Marshal(map[string]any{
		"model":   model,
		"choices": []any{map[string]any{"message": map[string]any{"content": content}, "finish_reason": "stop"}},
		"usage":   map[string]any{"prompt_tokens": 111, "completion_tokens": 222},
	})
	return exchange{status: 200, reply: string(js)}
}

func limited(msg string, retryAfter string) exchange {
	js, _ := json.Marshal(map[string]any{"error": map[string]any{"message": msg, "type": "tokens"}})
	ex := exchange{status: 429, reply: string(js)}
	if retryAfter != "" {
		ex.header = map[string]string{"retry-after": retryAfter}
	}
	return ex
}

const (
	perMinute = "Rate limit reached for model `m` in organization `o` service tier `on_demand` on tokens per minute (TPM): Limit 8000, Used 7900, Requested 1200. Please try again in 8.25s."
	perDay    = "Rate limit reached for model `m` in organization `o` service tier `on_demand` on tokens per day (TPD): Limit 200000, Used 199500, Requested 1200. Please try again in 7m12s."
)

func TestSendsAStrictStructuredOutputRequest(t *testing.T) {
	p, api, _, _ := newProvider(t, map[string][]exchange{"m-a": {ok(`{"title":"x"}`, "m-a")}})
	res, err := p.GenerateLesson(context.Background(), llm.LessonRequest{LessonTitle: "Consumer groups"})
	if err != nil {
		t.Fatal(err)
	}
	body := api.bodies[0]
	if body["model"] != "m-a" || body["max_completion_tokens"] != float64(3000) || body["reasoning_effort"] != "low" {
		t.Fatalf("body %v", body)
	}
	if api.auth[0] != "Bearer test-key" {
		t.Fatalf("auth %q", api.auth[0])
	}
	rf := body["response_format"].(map[string]any)
	js := rf["json_schema"].(map[string]any)
	if rf["type"] != "json_schema" || js["strict"] != true || js["name"] != "lesson_content" {
		t.Fatalf("response_format %v", rf)
	}
	if js["schema"].(map[string]any)["additionalProperties"] != false {
		t.Fatal("schema is not the derived strict lesson schema")
	}
	msg := body["messages"].([]any)[0].(map[string]any)
	if msg["role"] != "user" || !strings.Contains(msg["content"].(string), `"Consumer groups"`) {
		t.Fatalf("message %v", msg)
	}
	c := res.Call
	if string(res.Raw) != `{"title":"x"}` || c.Provider != "groq" || c.Model != "m-a" || c.Purpose != llm.PurposeLesson ||
		c.PromptTokens != 111 || c.CompletionTokens != 222 || c.Outcome != llm.OutcomeOK || len(res.Earlier) != 0 {
		t.Fatalf("result %s %+v %v", res.Raw, c, res.Earlier)
	}
}

func TestRemovesTheNullsStrictModeAllows(t *testing.T) {
	p, _, _, _ := newProvider(t, map[string][]exchange{"m-a": {ok(`{"a":1,"b":null,"c":[{"d":null,"e":"x"}]}`, "m-a")}})
	res, err := p.GenerateOutline(context.Background(), llm.OutlineRequest{Topic: "x"})
	if err != nil {
		t.Fatal(err)
	}
	if string(res.Raw) != `{"a":1,"c":[{"e":"x"}]}` {
		t.Fatalf("raw %s", res.Raw)
	}
	if got := string(withoutNulls([]byte(`{"a": 1.50, "t": "x"`))); got != `{"a": 1.50, "t": "x"` {
		t.Fatalf("invalid JSON changed: %s", got)
	}
	if got := string(withoutNulls([]byte(`{"a": 1.50}`))); got != `{"a": 1.50}` {
		t.Fatalf("JSON without nulls changed: %s", got)
	}
}

func TestMovesToTheNextModelOnA429AndSetsTheModelAside(t *testing.T) {
	p, api, c, cooledDown := newProvider(t, map[string][]exchange{
		"m-a": {limited(perDay, ""), ok(`{"n":3}`, "m-a")},
		"m-b": {limited(perMinute, "9"), ok(`{"n":2}`, "m-b")},
		"m-c": {ok(`{"n":1}`, "m-c")},
	})
	res, err := p.GenerateLesson(context.Background(), llm.LessonRequest{LessonTitle: "t"})
	if err != nil {
		t.Fatal(err)
	}
	if string(res.Raw) != `{"n":1}` || res.Call.Model != "m-c" {
		t.Fatalf("served by %s: %s", res.Call.Model, res.Raw)
	}
	if len(res.Earlier) != 2 || res.Earlier[0].Model != "m-a" || res.Earlier[1].Model != "m-b" ||
		res.Earlier[0].Outcome != llm.OutcomeRateLimited {
		t.Fatalf("earlier calls %+v", res.Earlier)
	}
	want := []cooled{{"m-a", "quota", 7*time.Minute + 12*time.Second}, {"m-b", "rate_limit", 9 * time.Second}}
	if len(*cooledDown) != 2 || (*cooledDown)[0] != want[0] || (*cooledDown)[1] != want[1] {
		t.Fatalf("cooldowns %+v, want %+v", *cooledDown, want)
	}

	// m-a and m-b are skipped without a request while set aside.
	if _, err := p.GenerateLesson(context.Background(), llm.LessonRequest{LessonTitle: "t"}); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(api.models(), ","); got != "m-a,m-b,m-c,m-c" {
		t.Fatalf("models called %s", got)
	}
	// m-b returns after its retry-after, m-a after its daily window.
	c.advance(10 * time.Second)
	res, _ = p.GenerateLesson(context.Background(), llm.LessonRequest{LessonTitle: "t"})
	if res.Call.Model != "m-b" {
		t.Fatalf("after 10s served by %s, want m-b", res.Call.Model)
	}
	c.advance(8 * time.Minute)
	res, _ = p.GenerateLesson(context.Background(), llm.LessonRequest{LessonTitle: "t"})
	if res.Call.Model != "m-a" {
		t.Fatalf("after the quota window served by %s, want m-a", res.Call.Model)
	}
}

func TestEveryModelOutOfQuotaIsAQuotaError(t *testing.T) {
	p, api, _, _ := newProvider(t, map[string][]exchange{
		"m-a": {limited(perDay, "3600")},
		"m-b": {limited(perDay, "600")},
		"m-c": {limited(perDay, "1200")},
	})
	_, err := p.GenerateLesson(context.Background(), llm.LessonRequest{LessonTitle: "t"})
	e, ok := llm.AsError(err)
	if !ok || !e.Quota || e.Retryable || e.Outcome != llm.OutcomeRateLimited || e.RetryAfter != 10*time.Minute {
		t.Fatalf("error %+v", err)
	}
	if e.Call.Model != "m-c" || len(e.Earlier) != 2 {
		t.Fatalf("calls %+v / %+v", e.Call, e.Earlier)
	}

	// Asked again while every model is set aside: no request, one local record.
	_, err = p.GenerateLesson(context.Background(), llm.LessonRequest{LessonTitle: "t"})
	e, _ = llm.AsError(err)
	if !e.Quota || e.Call.Model != "m-b" || e.Call.LatencyMs != 0 || e.Call.Provider != "groq" || len(api.models()) != 3 {
		t.Fatalf("second call %+v, %d requests", e, len(api.models()))
	}
}

func TestPerMinuteLimitsOnEveryModelAreRetryableNotQuota(t *testing.T) {
	p, _, _, _ := newProvider(t, map[string][]exchange{
		"m-a": {limited(perMinute, "")},
		"m-b": {limited(perDay, "")},
		"m-c": {limited(perMinute, "2")},
	})
	_, err := p.GenerateLesson(context.Background(), llm.LessonRequest{LessonTitle: "t"})
	e, ok := llm.AsError(err)
	if !ok || e.Quota || !e.Retryable || e.RetryAfter != 2*time.Second {
		t.Fatalf("error %+v", err)
	}
}

func TestMapsFailures(t *testing.T) {
	cases := []struct {
		name      string
		ex        exchange
		outcome   llm.Outcome
		retryable bool
	}{
		{"server error", exchange{status: 503, reply: `{"error":{"message":"overloaded"}}`}, llm.OutcomeError, true},
		{"bad key", exchange{status: 401, reply: `{"error":{"message":"Invalid API Key","type":"invalid_request_error"}}`}, llm.OutcomeError, false},
		{"schema check (best-effort mode)", exchange{status: 400, reply: `{"error":{"message":"Generated JSON does not match the expected schema. Please adjust your prompt.","type":"invalid_request_error"}}`}, llm.OutcomeInvalidSchema, true},
		{"content filter", ok("", "m-a"), llm.OutcomeSafety, false},
		{"no choices", exchange{status: 200, reply: `{"choices":[]}`}, llm.OutcomeError, true},
	}
	cases[3].ex.reply = strings.Replace(cases[3].ex.reply, `"stop"`, `"content_filter"`, 1)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p, api, _, _ := newProvider(t, map[string][]exchange{"m-a": {tc.ex}})
			_, err := p.GenerateOutline(context.Background(), llm.OutlineRequest{Topic: "x"})
			e, ok := llm.AsError(err)
			if !ok {
				t.Fatalf("want *llm.Error, got %v", err)
			}
			if e.Outcome != tc.outcome || e.Retryable != tc.retryable || e.Call.Outcome != tc.outcome || e.Quota {
				t.Fatalf("got %+v", e)
			}
			if strings.Contains(e.Msg, "test-key") {
				t.Fatal("API key leaked into the error message")
			}
			if len(api.models()) != 1 {
				t.Fatalf("a non-429 failure moved on to another model: %v", api.models())
			}
		})
	}
}

func TestRetryWait(t *testing.T) {
	cases := []struct {
		header, msg string
		quota       bool
		want        time.Duration
	}{
		{"12", perDay, true, 12 * time.Second},
		{"0.5", "", false, 500 * time.Millisecond},
		{"", perDay, true, 7*time.Minute + 12*time.Second},
		{"", perMinute, false, 8250 * time.Millisecond},
		{"", "Please try again in 1h2m3s.", true, time.Hour + 2*time.Minute + 3*time.Second},
		{"", "no hint", true, time.Hour},
		{"", "no hint", false, 10 * time.Second},
	}
	for _, tc := range cases {
		if got := retryWait(tc.header, tc.msg, tc.quota); got != tc.want {
			t.Errorf("retryWait(%q, %q, %v) = %v, want %v", tc.header, tc.msg, tc.quota, got, tc.want)
		}
	}
	if !isDailyLimit(perDay) || isDailyLimit(perMinute) || !isDailyLimit("... requests per day (RPD) ...") {
		t.Fatal("isDailyLimit")
	}
}

func TestRepairUsesTheContractsDerivedSchema(t *testing.T) {
	p, api, _, _ := newProvider(t, map[string][]exchange{"m-a": {ok(`{}`, "m-a")}})
	if _, err := p.Repair(context.Background(), llm.RepairRequest{Contract: contracts.CourseOutline, Original: []byte(`{}`), Problems: []string{"x"}}); err != nil {
		t.Fatal(err)
	}
	js := api.bodies[0]["response_format"].(map[string]any)["json_schema"].(map[string]any)
	if js["name"] != "course_outline" {
		t.Fatalf("name %v", js["name"])
	}
	if _, ok := js["schema"].(map[string]any)["properties"].(map[string]any)["modules"]; !ok {
		t.Fatal("repair did not send the outline schema")
	}
	if _, err := p.Repair(context.Background(), llm.RepairRequest{Contract: "nope"}); err == nil {
		t.Fatal("unknown contract accepted")
	}
}

func TestNewRequiresAKeyAndDefaultsTheModels(t *testing.T) {
	if _, _, err := New(Config{}, set(t)); err == nil {
		t.Fatal("missing key accepted")
	}
	p, _, err := New(Config{APIKey: "k"}, set(t))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(p.cfg.Models, ",") != "openai/gpt-oss-120b,qwen/qwen3.8-27b,openai/gpt-oss-20b" {
		t.Fatalf("models %v", p.cfg.Models)
	}
}

// busyFor is a limiter with no slot for the listed models (and their waits).
type busyFor map[string]time.Duration

func (b busyFor) Wait(_ context.Context, provider, model string) error {
	if w, ok := b[model]; ok {
		return &llm.Busy{Provider: provider, Model: model, Wait: w}
	}
	return nil
}

func TestAModelWithNoLimiterSlotIsSkippedForTheNext(t *testing.T) {
	p, api, _, _ := newProvider(t, map[string][]exchange{"m-b": {ok(`{"n":2}`, "m-b")}})
	p.cfg.Limiter = busyFor{"m-a": 5 * time.Second}
	res, err := p.GenerateLesson(context.Background(), llm.LessonRequest{LessonTitle: "t"})
	if err != nil || res.Call.Model != "m-b" || len(res.Earlier) != 0 {
		t.Fatalf("got %+v %v", res, err)
	}
	if got := strings.Join(api.models(), ","); got != "m-b" {
		t.Fatalf("requests %s: the busy model must not be called", got)
	}

	p.cfg.Limiter = busyFor{"m-a": 5 * time.Second, "m-b": 2 * time.Second, "m-c": 9 * time.Second}
	_, err = p.GenerateLesson(context.Background(), llm.LessonRequest{LessonTitle: "t"})
	e, isLLM := llm.AsError(err)
	if !isLLM || e.Outcome != llm.OutcomeRateLimited || !e.Retryable || e.Quota || e.RetryAfter != 2*time.Second ||
		e.Call.LatencyMs != 0 || e.Call.Model != "m-b" {
		t.Fatalf("every model busy: got %+v", err)
	}
}
