package generate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Sourav108/text-to-learn/worker/internal/contracts"
	"github.com/Sourav108/text-to-learn/worker/internal/llm"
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

var req = Request{
	Topic: "Kafka", TopicNorm: "kafka", PromptVersion: 1,
	Constraints: llm.Constraints{Modules: llm.Range{Min: 3, Max: 6}, LessonsPerModule: llm.Range{Min: 3, Max: 5}},
}

var lessonReq = llm.LessonRequest{
	LessonID: "01937a8e-0000-7000-8000-000000000003", PromptVersion: 1,
	CourseTitle: "Introduction to Kafka", ModuleTitle: "Consuming messages",
	ModuleObjectives: []string{"Explain consumer groups"}, LessonTitle: "Consumer groups",
	SiblingLessonTitles: []string{"Consumer basics", "Offsets and commits"},
}

func TestOutlineSatisfiesTheContractAndRecordsOneCall(t *testing.T) {
	s := set(t)
	raw, usage, err := New(fake.New(fake.Config{Seed: 3}), s).Outline(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Validate(contracts.CourseOutline, raw); err != nil {
		t.Fatalf("outline violates its contract: %v", err)
	}
	if len(usage.Calls) != 1 || usage.Calls[0].Purpose != llm.PurposeOutline || usage.Calls[0].Outcome != llm.OutcomeOK {
		t.Fatalf("usage %+v", usage)
	}
}

func TestLessonSatisfiesTheContractAndKeepsTheRequestedTitle(t *testing.T) {
	s := set(t)
	raw, usage, err := New(fake.New(fake.Config{Seed: 3}), s).Lesson(context.Background(), lessonReq)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Validate(contracts.LessonContent, raw); err != nil {
		t.Fatalf("lesson violates its contract: %v", err)
	}
	var parsed Lesson
	_ = json.Unmarshal(raw, &parsed)
	if parsed.Title != lessonReq.LessonTitle {
		t.Fatalf("title %q", parsed.Title)
	}
	if len(usage.Calls) != 1 || usage.Calls[0].Purpose != llm.PurposeLesson || usage.Calls[0].Provider != "fake" {
		t.Fatalf("usage %+v", usage)
	}
}

// scripted wraps the fake provider and replaces the lesson output (and,
// if repair is set, the repair output).
type scripted struct {
	*fake.Provider
	lesson func(llm.Result) (llm.Result, error)
	repair func(llm.Result) (llm.Result, error)
}

func (s scripted) GenerateLesson(ctx context.Context, r llm.LessonRequest) (llm.Result, error) {
	res, err := s.Provider.GenerateLesson(ctx, r)
	if err != nil {
		return res, err
	}
	return s.lesson(res)
}

func (s scripted) Repair(ctx context.Context, r llm.RepairRequest) (llm.Result, error) {
	res, err := s.Provider.Repair(ctx, r)
	if err != nil || s.repair == nil {
		return res, err
	}
	return s.repair(res)
}

// once is a policy with a single attempt (no retries).
var once = WithRetry(RetryPolicy{MaxAttempts: 1})

// fast is a policy with three attempts and no real waiting.
func fast(s *Service) {
	s.retry = RetryPolicy{MaxAttempts: 3, BaseDelay: time.Millisecond, MaxDelay: 4 * time.Millisecond}
}

// metrics counts what a Service reports.
type metrics struct {
	mu      sync.Mutex
	repairs map[bool]int
	retries map[string]int
	served  map[string]int
}

func newMetrics() *metrics {
	return &metrics{repairs: map[bool]int{}, retries: map[string]int{}, served: map[string]int{}}
}

func (m *metrics) Served(_, provider, model string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.served[provider+"/"+model]++
}

func (m *metrics) Repair(_ string, ok bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.repairs[ok]++
}

func (m *metrics) Retry(_, class string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.retries[class]++
}

func outcomes(u Usage) string {
	var out []string
	for _, c := range u.Calls {
		out = append(out, string(c.Purpose)+":"+string(c.Outcome))
	}
	return strings.Join(out, ",")
}

func mutate(res llm.Result, change func(map[string]any)) llm.Result {
	var doc map[string]any
	_ = json.Unmarshal(res.Raw, &doc)
	change(doc)
	res.Raw, _ = json.Marshal(doc)
	return res
}

func TestEveryLessonIsValidatedAgainstTheFullContract(t *testing.T) {
	// Each case breaks the lesson and, for invalid output, the repair the same
	// way, with a single attempt: the failure is reported with every call.
	cases := []struct {
		name     string
		lesson   func(llm.Result) (llm.Result, error)
		class    string
		outcomes string
		msg      string
	}{
		{"truncated JSON", func(r llm.Result) (llm.Result, error) {
			r.Raw = r.Raw[:len(r.Raw)/2]
			return r, nil
		}, ClassInvalidSyntax, "LESSON:INVALID_SYNTAX,REPAIR:INVALID_SYNTAX", "lesson after repair: response is not valid JSON"},
		{"schema violation a provider schema would not catch", func(r llm.Result) (llm.Result, error) {
			// additionalProperties is dropped from what Gemini is sent; the contract still forbids it.
			return mutate(r, func(d map[string]any) { d["extra"] = true }), nil
		}, ClassInvalidSchema, "LESSON:INVALID_SCHEMA,REPAIR:INVALID_SCHEMA", "lesson"},
		{"heading level the derived range allows but the contract does not", func(r llm.Result) (llm.Result, error) {
			return mutate(r, func(d map[string]any) {
				d["blocks"].([]any)[0].(map[string]any)["level"] = 2.5
			}), nil
		}, ClassInvalidSchema, "LESSON:INVALID_SCHEMA,REPAIR:INVALID_SCHEMA", "lesson"},
		{"duplicate MCQ options", func(r llm.Result) (llm.Result, error) {
			return mutate(r, func(d map[string]any) {
				d["mcqs"].([]any)[0].(map[string]any)["options"] = []string{"A", "B", "a", "D"}
			}), nil
		}, ClassInvalidSemantic, "LESSON:INVALID_SEMANTIC,REPAIR:INVALID_SEMANTIC", "duplicate option"},
		{"wrong lesson title", func(r llm.Result) (llm.Result, error) {
			return mutate(r, func(d map[string]any) { d["title"] = "Something else entirely" }), nil
		}, ClassInvalidSemantic, "LESSON:INVALID_SEMANTIC,REPAIR:INVALID_SEMANTIC", "does not match requested"},
		{"rate limited", func(r llm.Result) (llm.Result, error) {
			c := r.Call
			c.Outcome = llm.OutcomeRateLimited
			return llm.Result{}, &llm.Error{Outcome: llm.OutcomeRateLimited, Retryable: true, Msg: "quota", Call: c}
		}, ClassRateLimited, "LESSON:RATE_LIMITED", "quota"},
		{"safety block", func(r llm.Result) (llm.Result, error) {
			c := r.Call
			c.Outcome = llm.OutcomeSafety
			return llm.Result{}, &llm.Error{Outcome: llm.OutcomeSafety, Msg: "blocked", Call: c}
		}, ClassSafety, "LESSON:SAFETY", "blocked"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := scripted{Provider: fake.New(fake.Config{Seed: 3}), lesson: tc.lesson, repair: tc.lesson}
			_, usage, err := New(p, set(t), once).Lesson(context.Background(), lessonReq)
			var f *Failure
			if !errors.As(err, &f) {
				t.Fatalf("want *Failure, got %v", err)
			}
			if f.Class != tc.class || !strings.Contains(f.Msg, tc.msg) {
				t.Fatalf("got %s: %s", f.Class, f.Msg)
			}
			if got := outcomes(usage); got != tc.outcomes {
				t.Fatalf("calls recorded as %s, want %s", got, tc.outcomes)
			}
		})
	}
}

func TestOutlineOutsideTheRequestedBoundsIsSemanticallyInvalid(t *testing.T) {
	narrow := req
	narrow.Constraints.Modules = llm.Range{Min: 5, Max: 6}
	// The fake respects bounds, so ask it for 3 modules and check against 5-6.
	p := boundsLiar{fake.New(fake.Config{Seed: 1})}
	_, usage, err := New(p, set(t), once).Outline(context.Background(), narrow)
	var f *Failure
	if !errors.As(err, &f) || f.Class != ClassInvalidSemantic || !strings.Contains(f.Msg, "modules, want 5-6") {
		t.Fatalf("got %v", err)
	}
	if got := outcomes(usage); got != "OUTLINE:INVALID_SEMANTIC,REPAIR:INVALID_SEMANTIC" {
		t.Fatalf("usage %s", got)
	}
}

// boundsLiar ignores the requested module bounds, in generation and repair.
type boundsLiar struct{ *fake.Provider }

func (b boundsLiar) GenerateOutline(ctx context.Context, r llm.OutlineRequest) (llm.Result, error) {
	r.Constraints.Modules = llm.Range{Min: 3, Max: 3}
	return b.Provider.GenerateOutline(ctx, r)
}

func (b boundsLiar) Repair(ctx context.Context, r llm.RepairRequest) (llm.Result, error) {
	o := *r.Outline
	o.Constraints.Modules = llm.Range{Min: 3, Max: 3}
	r.Outline = &o
	return b.Provider.Repair(ctx, r)
}

func TestTimeoutIsReportedAsTimeout(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, _, err := New(fake.New(fake.Config{Seed: 1, Latency: time.Second}), set(t)).Lesson(ctx, lessonReq)
	var f *Failure
	if !errors.As(err, &f) || f.Class != ClassTimeout {
		t.Fatalf("got %v", err)
	}
}

func TestInjectedProviderFailuresSurfaceAsProviderErrors(t *testing.T) {
	for name, call := range map[string]func(*Service) (Usage, error){
		"outline": func(s *Service) (Usage, error) {
			_, u, err := s.Outline(context.Background(), req)
			return u, err
		},
		"lesson": func(s *Service) (Usage, error) {
			_, u, err := s.Lesson(context.Background(), lessonReq)
			return u, err
		},
	} {
		t.Run(name, func(t *testing.T) {
			m := newMetrics()
			usage, err := call(New(fake.New(fake.Config{Seed: 1, FailureRate: 1}), set(t), fast, WithMetrics(m)))
			var f *Failure
			if !errors.As(err, &f) || f.Class != ClassProviderError {
				t.Fatalf("got %+v", err)
			}
			// Retryable, so all three attempts ran and the task failed because they ran out.
			if f.Attempts != 3 || !f.Retryable || f.FirstFailedAt.IsZero() {
				t.Fatalf("attempts %d, retryable %v, first failed %v", f.Attempts, f.Retryable, f.FirstFailedAt)
			}
			upper := strings.ToUpper(name)
			if got, want := outcomes(usage), upper+":ERROR,"+upper+":ERROR,"+upper+":ERROR"; got != want {
				t.Fatalf("usage %s, want %s", got, want)
			}
			if m.retries[ClassProviderError] != 2 {
				t.Fatalf("retries reported: %v", m.retries)
			}
		})
	}
}

func TestInvalidOutputIsRepairedWithinTheSameAttempt(t *testing.T) {
	m := newMetrics()
	p := scripted{Provider: fake.New(fake.Config{Seed: 3}), lesson: func(r llm.Result) (llm.Result, error) {
		r.Raw = r.Raw[:len(r.Raw)/2]
		return r, nil
	}}
	raw, usage, err := New(p, set(t), once, WithMetrics(m)).Lesson(context.Background(), lessonReq)
	if err != nil {
		t.Fatal(err)
	}
	var parsed Lesson
	if err := json.Unmarshal(raw, &parsed); err != nil || parsed.Title != lessonReq.LessonTitle {
		t.Fatalf("repaired lesson %s (%v)", raw, err)
	}
	if got := outcomes(usage); got != "LESSON:INVALID_SYNTAX,REPAIR:OK" {
		t.Fatalf("usage %s", got)
	}
	if m.repairs[true] != 1 || m.repairs[false] != 0 {
		t.Fatalf("repairs reported: %v", m.repairs)
	}
}

// failing fails its first n lesson calls with a retryable provider error.
type failing struct {
	*fake.Provider
	n     int
	calls int
	tries []int
}

func (f *failing) GenerateLesson(ctx context.Context, r llm.LessonRequest) (llm.Result, error) {
	f.calls++
	f.tries = append(f.tries, r.Attempt.Try)
	if f.calls <= f.n {
		return llm.Result{}, &llm.Error{Outcome: llm.OutcomeError, Retryable: true, Msg: "503",
			Call: llm.Call{Purpose: llm.PurposeLesson, Provider: "fake", Outcome: llm.OutcomeError}}
	}
	return f.Provider.GenerateLesson(ctx, r)
}

func TestRetryableFailuresAreRetriedWithBackoffUntilOneSucceeds(t *testing.T) {
	p := &failing{Provider: fake.New(fake.Config{Seed: 3}), n: 2}
	s := New(p, set(t), WithRetry(RetryPolicy{MaxAttempts: 3, BaseDelay: 2 * time.Second, MaxDelay: 8 * time.Second}))
	var slept []time.Duration
	s.sleep = func(_ context.Context, d time.Duration) error {
		slept = append(slept, d)
		return nil
	}
	s.roll = func() float64 { return 0.999 }
	req := lessonReq
	req.Attempt.Delivery = 2
	_, usage, err := s.Lesson(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if got := outcomes(usage); got != "LESSON:ERROR,LESSON:ERROR,LESSON:OK" {
		t.Fatalf("usage %s", got)
	}
	if fmt.Sprint(p.tries) != "[1 2 3]" {
		t.Fatalf("tries %v", p.tries)
	}
	// Full jitter under a 2s, then 4s ceiling.
	if len(slept) != 2 || slept[0] >= 2*time.Second || slept[0] < 1900*time.Millisecond ||
		slept[1] >= 4*time.Second || slept[1] < 3900*time.Millisecond {
		t.Fatalf("slept %v", slept)
	}
}

func TestTerminalErrorsAreNotRetried(t *testing.T) {
	p := scripted{Provider: fake.New(fake.Config{Seed: 3}), lesson: func(r llm.Result) (llm.Result, error) {
		c := r.Call
		c.Outcome = llm.OutcomeSafety
		return llm.Result{}, &llm.Error{Outcome: llm.OutcomeSafety, Msg: "blocked", Call: c}
	}}
	_, usage, err := New(p, set(t), fast).Lesson(context.Background(), lessonReq)
	var f *Failure
	if !errors.As(err, &f) || f.Class != ClassSafety || f.Retryable || f.Attempts != 1 {
		t.Fatalf("got %+v", f)
	}
	if len(usage.Calls) != 1 {
		t.Fatalf("usage %s", outcomes(usage))
	}
}

func TestBackoffIsFullJitterUnderADoublingCappedCeiling(t *testing.T) {
	p := DefaultRetryPolicy()
	for n, ceiling := range map[int]time.Duration{1: 2 * time.Second, 2: 4 * time.Second, 3: 8 * time.Second, 4: 8 * time.Second, 10: 8 * time.Second} {
		if d := p.Backoff(n, 0); d != 0 {
			t.Errorf("attempt %d, roll 0: %v", n, d)
		}
		if d := p.Backoff(n, 0.5); d != ceiling/2 {
			t.Errorf("attempt %d, roll 0.5: %v, want %v", n, d, ceiling/2)
		}
		if d := p.Backoff(n, 0.999999); d >= ceiling {
			t.Errorf("attempt %d: %v not under %v", n, d, ceiling)
		}
	}
}

func TestRetryWaitThatOutlivesTheTaskIsATimeout(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	s := New(fake.New(fake.Config{Seed: 1, FailureRate: 1}), set(t),
		WithRetry(RetryPolicy{MaxAttempts: 3, BaseDelay: time.Hour, MaxDelay: time.Hour}))
	s.roll = func() float64 { return 0.5 }
	_, _, err := s.Lesson(ctx, lessonReq)
	var f *Failure
	if !errors.As(err, &f) || f.Class != ClassTimeout || f.Attempts != 1 || !strings.Contains(f.Msg, "PROVIDER_ERROR") {
		t.Fatalf("got %+v", err)
	}
}

// The fake provider's failure and invalid-JSON rates drive retries and
// repairs. With both at 30%, an attempt fails about 41% of the time (30%
// provider failure, plus 21% invalid output times a 51% failed repair), so a
// lesson exhausts its 3 attempts about 7% of the time: over 100 seeded
// lessons, most succeed, and every failure is one that ran out of attempts.
func TestFakeProviderRatesDriveRetriesAndRepairs(t *testing.T) {
	m := newMetrics()
	s := New(fake.New(fake.Config{Seed: 11, FailureRate: 0.3, InvalidJSONRate: 0.3}), set(t), fast, WithMetrics(m))
	failed := 0
	for i := range 100 {
		r := lessonReq
		r.LessonID = fmt.Sprintf("lesson-%d", i)
		_, _, err := s.Lesson(context.Background(), r)
		if err == nil {
			continue
		}
		failed++
		var f *Failure
		if !errors.As(err, &f) || f.Attempts != 3 || !f.Retryable {
			t.Fatalf("lesson %d: %+v", i, err)
		}
	}
	if failed == 0 || failed > 20 {
		t.Fatalf("%d of 100 lessons failed, expected about 7", failed)
	}
	if m.repairs[true] == 0 || m.repairs[false] == 0 {
		t.Fatalf("repairs: %v", m.repairs)
	}
	if m.retries[ClassProviderError] == 0 {
		t.Fatalf("retries: %v", m.retries)
	}
}

// A rate limit's retry-after is a floor under the jittered backoff, and calls
// a provider made inside one request (Earlier) are recorded in usage.
func TestRetryAfterIsAFloorAndEarlierCallsAreRecorded(t *testing.T) {
	first := true
	p := scripted{Provider: fake.New(fake.Config{Seed: 3}), lesson: func(r llm.Result) (llm.Result, error) {
		if first {
			first = false
			c := r.Call
			c.Outcome = llm.OutcomeRateLimited
			return llm.Result{}, &llm.Error{
				Outcome: llm.OutcomeRateLimited, Retryable: true, RetryAfter: 30 * time.Second, Msg: "429", Call: c,
				Earlier: []llm.Call{{Purpose: llm.PurposeLesson, Provider: "groq", Model: "m-a", Outcome: llm.OutcomeRateLimited}},
			}
		}
		r.Earlier = []llm.Call{{Purpose: llm.PurposeLesson, Provider: "gemini", Model: "g", Outcome: llm.OutcomeRateLimited}}
		return r, nil
	}}
	m := newMetrics()
	s := New(p, set(t), WithMetrics(m), WithRetry(RetryPolicy{MaxAttempts: 3, BaseDelay: 2 * time.Second, MaxDelay: 8 * time.Second}))
	var slept []time.Duration
	s.sleep = func(_ context.Context, d time.Duration) error {
		slept = append(slept, d)
		return nil
	}
	_, usage, err := s.Lesson(context.Background(), lessonReq)
	if err != nil {
		t.Fatal(err)
	}
	if len(slept) != 1 || slept[0] != 30*time.Second {
		t.Fatalf("slept %v, want the 30s retry-after, not the jittered 0-2s", slept)
	}
	var got []string
	for _, c := range usage.Calls {
		got = append(got, c.Provider+":"+string(c.Outcome))
	}
	if strings.Join(got, ",") != "groq:RATE_LIMITED,fake:RATE_LIMITED,gemini:RATE_LIMITED,fake:OK" {
		t.Fatalf("usage %v", got)
	}
	if m.served["fake/fake-1"] != 1 {
		t.Fatalf("served %v", m.served)
	}
}
