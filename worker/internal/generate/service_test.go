package generate

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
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

func TestGeneratesACourseThatSatisfiesTheResponseContract(t *testing.T) {
	s := set(t)
	resp, err := New(fake.New(fake.Config{Seed: 3}), s, 4).Generate(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(resp)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Validate(contracts.GenerateResponse, body); err != nil {
		t.Fatalf("response violates its contract: %v", err)
	}
	var outline Outline
	_ = json.Unmarshal(resp.Outline, &outline)
	lessons := 0
	for m, mod := range outline.Modules {
		if len(resp.Lessons[m]) != len(mod.Lessons) {
			t.Fatalf("module %d: %d lessons for %d outline entries", m, len(resp.Lessons[m]), len(mod.Lessons))
		}
		lessons += len(mod.Lessons)
	}
	if got := len(resp.Usage.Calls); got != lessons+1 {
		t.Fatalf("%d calls recorded, want %d", got, lessons+1)
	}
	for _, c := range resp.Usage.Calls {
		if c.Outcome != llm.OutcomeOK || c.Provider != "fake" {
			t.Fatalf("call %+v", c)
		}
	}
}

func TestLessonsRunInParallel(t *testing.T) {
	p := fake.New(fake.Config{Seed: 3, Latency: 100 * time.Millisecond})
	start := time.Now()
	resp, err := New(p, set(t), 12).Generate(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	lessons := len(resp.Usage.Calls) - 1
	// Sequential would take (1 + lessons) * 100ms; parallel takes about 2 * 100ms.
	if elapsed := time.Since(start); elapsed > time.Duration(lessons)*100*time.Millisecond/2 {
		t.Fatalf("%d lessons took %v; not parallel", lessons, elapsed)
	}
}

// scripted wraps the fake provider and replaces one lesson's output.
type scripted struct {
	*fake.Provider
	lesson func(llm.LessonRequest, llm.Result) (llm.Result, error)
}

func (s scripted) GenerateLesson(ctx context.Context, r llm.LessonRequest) (llm.Result, error) {
	res, err := s.Provider.GenerateLesson(ctx, r)
	if err != nil || r.ModuleIndex != 1 || r.LessonIndex != 0 {
		return res, err
	}
	return s.lesson(r, res)
}

func run(t *testing.T, lesson func(llm.LessonRequest, llm.Result) (llm.Result, error)) *Failure {
	t.Helper()
	p := scripted{Provider: fake.New(fake.Config{Seed: 3}), lesson: lesson}
	_, err := New(p, set(t), 1).Generate(context.Background(), req)
	var f *Failure
	if !errors.As(err, &f) {
		t.Fatalf("want *Failure, got %v", err)
	}
	return f
}

func mutate(res llm.Result, change func(map[string]any)) llm.Result {
	var doc map[string]any
	_ = json.Unmarshal(res.Raw, &doc)
	change(doc)
	res.Raw, _ = json.Marshal(doc)
	return res
}

func TestEveryResponseIsValidatedAgainstTheFullContract(t *testing.T) {
	cases := []struct {
		name    string
		lesson  func(llm.LessonRequest, llm.Result) (llm.Result, error)
		class   string
		outcome llm.Outcome
		msg     string
	}{
		{"truncated JSON", func(_ llm.LessonRequest, r llm.Result) (llm.Result, error) {
			r.Raw = r.Raw[:len(r.Raw)/2]
			return r, nil
		}, ClassInvalidSyntax, llm.OutcomeInvalidSyntax, "lesson 2.1: response is not valid JSON"},
		{"schema violation a provider schema would not catch", func(_ llm.LessonRequest, r llm.Result) (llm.Result, error) {
			// additionalProperties is dropped from what Gemini is sent; the contract still forbids it.
			return mutate(r, func(d map[string]any) { d["extra"] = true }), nil
		}, ClassInvalidSchema, llm.OutcomeInvalidSchema, "lesson 2.1"},
		{"heading level the derived range allows but the contract does not", func(_ llm.LessonRequest, r llm.Result) (llm.Result, error) {
			return mutate(r, func(d map[string]any) {
				d["blocks"].([]any)[0].(map[string]any)["level"] = 2.5
			}), nil
		}, ClassInvalidSchema, llm.OutcomeInvalidSchema, "lesson 2.1"},
		{"duplicate MCQ options", func(_ llm.LessonRequest, r llm.Result) (llm.Result, error) {
			return mutate(r, func(d map[string]any) {
				d["mcqs"].([]any)[0].(map[string]any)["options"] = []string{"A", "B", "a", "D"}
			}), nil
		}, ClassInvalidSemantic, llm.OutcomeInvalidSemantic, "duplicate option"},
		{"wrong lesson title", func(_ llm.LessonRequest, r llm.Result) (llm.Result, error) {
			return mutate(r, func(d map[string]any) { d["title"] = "Something else entirely" }), nil
		}, ClassInvalidSemantic, llm.OutcomeInvalidSemantic, "does not match requested"},
		{"rate limited", func(_ llm.LessonRequest, r llm.Result) (llm.Result, error) {
			c := r.Call
			c.Outcome = llm.OutcomeRateLimited
			return llm.Result{}, &llm.Error{Outcome: llm.OutcomeRateLimited, Retryable: true, Msg: "quota", Call: c}
		}, ClassRateLimited, llm.OutcomeRateLimited, "quota"},
		{"safety block", func(_ llm.LessonRequest, r llm.Result) (llm.Result, error) {
			c := r.Call
			c.Outcome = llm.OutcomeSafety
			return llm.Result{}, &llm.Error{Outcome: llm.OutcomeSafety, Msg: "blocked", Call: c}
		}, ClassSafety, llm.OutcomeSafety, "blocked"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := run(t, tc.lesson)
			if f.Class != tc.class || !strings.Contains(f.Msg, tc.msg) {
				t.Fatalf("got %s: %s", f.Class, f.Msg)
			}
			last := f.Usage.Calls[len(f.Usage.Calls)-1]
			if last.Outcome != tc.outcome {
				t.Fatalf("failing call recorded as %s, want %s", last.Outcome, tc.outcome)
			}
			if f.Usage.Calls[0].Purpose != llm.PurposeOutline || f.Usage.Calls[0].Outcome != llm.OutcomeOK {
				t.Fatalf("outline call not recorded: %+v", f.Usage.Calls[0])
			}
		})
	}
}

func TestOutlineOutsideTheRequestedBoundsIsSemanticallyInvalid(t *testing.T) {
	narrow := req
	narrow.Constraints.Modules = llm.Range{Min: 5, Max: 6}
	// The fake respects bounds, so ask it for 3 modules and check against 5-6.
	p := boundsLiar{fake.New(fake.Config{Seed: 1})}
	_, err := New(p, set(t), 1).Generate(context.Background(), narrow)
	var f *Failure
	if !errors.As(err, &f) || f.Class != ClassInvalidSemantic || !strings.Contains(f.Msg, "modules, want 5-6") {
		t.Fatalf("got %v", err)
	}
}

type boundsLiar struct{ *fake.Provider }

func (b boundsLiar) GenerateOutline(ctx context.Context, r llm.OutlineRequest) (llm.Result, error) {
	r.Constraints.Modules = llm.Range{Min: 3, Max: 3}
	return b.Provider.GenerateOutline(ctx, r)
}

func TestTimeoutIsReportedAsTimeout(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := New(fake.New(fake.Config{Seed: 1, Latency: time.Second}), set(t), 4).Generate(ctx, req)
	var f *Failure
	if !errors.As(err, &f) || f.Class != ClassTimeout {
		t.Fatalf("got %v", err)
	}
}

func TestInjectedProviderFailuresSurfaceAsProviderErrors(t *testing.T) {
	_, err := New(fake.New(fake.Config{Seed: 1, FailureRate: 1}), set(t), 4).Generate(context.Background(), req)
	var f *Failure
	if !errors.As(err, &f) || f.Class != ClassProviderError || len(f.Usage.Calls) != 1 || f.Usage.Calls[0].Outcome != llm.OutcomeError {
		t.Fatalf("got %+v", err)
	}
}
