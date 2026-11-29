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

// scripted wraps the fake provider and replaces the lesson output.
type scripted struct {
	*fake.Provider
	lesson func(llm.Result) (llm.Result, error)
}

func (s scripted) GenerateLesson(ctx context.Context, r llm.LessonRequest) (llm.Result, error) {
	res, err := s.Provider.GenerateLesson(ctx, r)
	if err != nil {
		return res, err
	}
	return s.lesson(res)
}

func mutate(res llm.Result, change func(map[string]any)) llm.Result {
	var doc map[string]any
	_ = json.Unmarshal(res.Raw, &doc)
	change(doc)
	res.Raw, _ = json.Marshal(doc)
	return res
}

func TestEveryLessonIsValidatedAgainstTheFullContract(t *testing.T) {
	cases := []struct {
		name    string
		lesson  func(llm.Result) (llm.Result, error)
		class   string
		outcome llm.Outcome
		msg     string
	}{
		{"truncated JSON", func(r llm.Result) (llm.Result, error) {
			r.Raw = r.Raw[:len(r.Raw)/2]
			return r, nil
		}, ClassInvalidSyntax, llm.OutcomeInvalidSyntax, "lesson: response is not valid JSON"},
		{"schema violation a provider schema would not catch", func(r llm.Result) (llm.Result, error) {
			// additionalProperties is dropped from what Gemini is sent; the contract still forbids it.
			return mutate(r, func(d map[string]any) { d["extra"] = true }), nil
		}, ClassInvalidSchema, llm.OutcomeInvalidSchema, "lesson"},
		{"heading level the derived range allows but the contract does not", func(r llm.Result) (llm.Result, error) {
			return mutate(r, func(d map[string]any) {
				d["blocks"].([]any)[0].(map[string]any)["level"] = 2.5
			}), nil
		}, ClassInvalidSchema, llm.OutcomeInvalidSchema, "lesson"},
		{"duplicate MCQ options", func(r llm.Result) (llm.Result, error) {
			return mutate(r, func(d map[string]any) {
				d["mcqs"].([]any)[0].(map[string]any)["options"] = []string{"A", "B", "a", "D"}
			}), nil
		}, ClassInvalidSemantic, llm.OutcomeInvalidSemantic, "duplicate option"},
		{"wrong lesson title", func(r llm.Result) (llm.Result, error) {
			return mutate(r, func(d map[string]any) { d["title"] = "Something else entirely" }), nil
		}, ClassInvalidSemantic, llm.OutcomeInvalidSemantic, "does not match requested"},
		{"rate limited", func(r llm.Result) (llm.Result, error) {
			c := r.Call
			c.Outcome = llm.OutcomeRateLimited
			return llm.Result{}, &llm.Error{Outcome: llm.OutcomeRateLimited, Retryable: true, Msg: "quota", Call: c}
		}, ClassRateLimited, llm.OutcomeRateLimited, "quota"},
		{"safety block", func(r llm.Result) (llm.Result, error) {
			c := r.Call
			c.Outcome = llm.OutcomeSafety
			return llm.Result{}, &llm.Error{Outcome: llm.OutcomeSafety, Msg: "blocked", Call: c}
		}, ClassSafety, llm.OutcomeSafety, "blocked"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := scripted{Provider: fake.New(fake.Config{Seed: 3}), lesson: tc.lesson}
			_, usage, err := New(p, set(t)).Lesson(context.Background(), lessonReq)
			var f *Failure
			if !errors.As(err, &f) {
				t.Fatalf("want *Failure, got %v", err)
			}
			if f.Class != tc.class || !strings.Contains(f.Msg, tc.msg) {
				t.Fatalf("got %s: %s", f.Class, f.Msg)
			}
			if len(usage.Calls) != 1 || usage.Calls[0].Outcome != tc.outcome {
				t.Fatalf("failing call recorded as %+v, want outcome %s", usage.Calls, tc.outcome)
			}
		})
	}
}

func TestOutlineOutsideTheRequestedBoundsIsSemanticallyInvalid(t *testing.T) {
	narrow := req
	narrow.Constraints.Modules = llm.Range{Min: 5, Max: 6}
	// The fake respects bounds, so ask it for 3 modules and check against 5-6.
	p := boundsLiar{fake.New(fake.Config{Seed: 1})}
	_, usage, err := New(p, set(t)).Outline(context.Background(), narrow)
	var f *Failure
	if !errors.As(err, &f) || f.Class != ClassInvalidSemantic || !strings.Contains(f.Msg, "modules, want 5-6") {
		t.Fatalf("got %v", err)
	}
	if len(usage.Calls) != 1 || usage.Calls[0].Outcome != llm.OutcomeInvalidSemantic {
		t.Fatalf("usage %+v", usage)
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
			usage, err := call(New(fake.New(fake.Config{Seed: 1, FailureRate: 1}), set(t)))
			var f *Failure
			if !errors.As(err, &f) || f.Class != ClassProviderError || len(usage.Calls) != 1 || usage.Calls[0].Outcome != llm.OutcomeError {
				t.Fatalf("got %+v, usage %+v", err, usage)
			}
		})
	}
}
