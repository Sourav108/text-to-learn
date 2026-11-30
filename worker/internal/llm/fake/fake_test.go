package fake

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/Sourav108/text-to-learn/worker/internal/contracts"
	"github.com/Sourav108/text-to-learn/worker/internal/llm"
)

func newSet(t *testing.T) *contracts.Set {
	t.Helper()
	set, err := contracts.Load("../../../../contracts")
	if err != nil {
		t.Fatal(err)
	}
	return set
}

var outlineReq = llm.OutlineRequest{
	Topic: "Kafka", TopicNorm: "kafka", PromptVersion: 1,
	Constraints: llm.Constraints{Modules: llm.Range{Min: 3, Max: 6}, LessonsPerModule: llm.Range{Min: 3, Max: 5}},
}

func lessonReq(m, l int) llm.LessonRequest {
	return llm.LessonRequest{LessonID: fmt.Sprintf("lesson-%d-%d", m, l), PromptVersion: 1,
		CourseTitle: "Introduction to Kafka", ModuleTitle: "Module 1", LessonTitle: "Lesson title"}
}

func TestOutputIsValidAgainstTheContracts(t *testing.T) {
	set := newSet(t)
	p := New(Config{Seed: 7})
	out, err := p.GenerateOutline(context.Background(), outlineReq)
	if err != nil {
		t.Fatal(err)
	}
	if err := set.Validate(contracts.CourseOutline, out.Raw); err != nil {
		t.Fatalf("outline: %v", err)
	}
	for m := range 3 {
		for l := range 3 {
			res, err := p.GenerateLesson(context.Background(), lessonReq(m, l))
			if err != nil {
				t.Fatal(err)
			}
			if err := set.Validate(contracts.LessonContent, res.Raw); err != nil {
				t.Fatalf("lesson %d.%d: %v", m, l, err)
			}
		}
	}
	lr := lessonReq(0, 0)
	rep, err := p.Repair(context.Background(), llm.RepairRequest{Contract: contracts.LessonContent, Original: []byte(`{"title":"T"`), Lesson: &lr})
	if err != nil {
		t.Fatal(err)
	}
	if err := set.Validate(contracts.LessonContent, rep.Raw); err != nil {
		t.Fatalf("repair: %v", err)
	}
	if !bytes.Contains(rep.Raw, []byte(`"title":"Lesson title"`)) {
		t.Errorf("repair must keep the requested title, got %s", rep.Raw)
	}
	if rep.Call.Purpose != llm.PurposeRepair {
		t.Errorf("purpose = %s", rep.Call.Purpose)
	}
	or := outlineReq
	rep, err = p.Repair(context.Background(), llm.RepairRequest{Contract: contracts.CourseOutline, Original: []byte(`{`), Outline: &or})
	if err != nil {
		t.Fatal(err)
	}
	if err := set.Validate(contracts.CourseOutline, rep.Raw); err != nil {
		t.Fatalf("outline repair: %v", err)
	}
	if _, err := p.Repair(context.Background(), llm.RepairRequest{Contract: contracts.LessonContent}); err == nil {
		t.Error("repair without the original request must fail")
	}
}

// Each try rolls its own dice: with a 50% failure rate, some lesson fails
// on its first try and succeeds on a later one, while the same try always
// gives the same outcome (a redelivered record repeats its result).
func TestEachAttemptRollsSeparatelyButIsReproducible(t *testing.T) {
	p := New(Config{Seed: 3, FailureRate: 0.5})
	ctx := context.Background()
	recovered := false
	for i := range 20 {
		req := lessonReq(i, 0)
		_, first := p.GenerateLesson(ctx, req)
		_, again := p.GenerateLesson(ctx, req)
		if (first == nil) != (again == nil) {
			t.Fatalf("lesson %d: same attempt gave different outcomes", i)
		}
		req.Attempt = llm.Attempt{Delivery: 0, Try: 2}
		if _, second := p.GenerateLesson(ctx, req); first != nil && second == nil {
			recovered = true
		}
	}
	if !recovered {
		t.Error("no lesson succeeded on its second try after failing its first")
	}
}

func TestSameSeedSameOutputRegardlessOfCallOrder(t *testing.T) {
	a, b := New(Config{Seed: 42}), New(Config{Seed: 42})
	ctx := context.Background()

	a1, _ := a.GenerateLesson(ctx, lessonReq(0, 0))
	a2, _ := a.GenerateLesson(ctx, lessonReq(1, 2))
	b2, _ := b.GenerateLesson(ctx, lessonReq(1, 2)) // reversed order
	b1, _ := b.GenerateLesson(ctx, lessonReq(0, 0))
	if !bytes.Equal(a1.Raw, b1.Raw) || !bytes.Equal(a2.Raw, b2.Raw) {
		t.Fatal("same seed and request gave different output")
	}

	// A different seed changes the random choices (e.g. answer indexes).
	other := New(Config{Seed: 43})
	differs := false
	for i := range 5 {
		x, _ := a.GenerateLesson(ctx, lessonReq(i, 0))
		y, _ := other.GenerateLesson(ctx, lessonReq(i, 0))
		differs = differs || !bytes.Equal(x.Raw, y.Raw)
	}
	if !differs {
		t.Fatal("seed has no effect on output")
	}
}

func TestRatesAreHonouredAndDeterministic(t *testing.T) {
	ctx := context.Background()
	count := func(seed uint64) (failures, invalid int) {
		p := New(Config{Seed: seed, FailureRate: 0.2, InvalidJSONRate: 0.3})
		set := newSet(t)
		for i := range 1000 {
			res, err := p.GenerateLesson(ctx, lessonReq(i/10, i%10))
			if err != nil {
				e, ok := llm.AsError(err)
				if !ok || e.Outcome != llm.OutcomeError || !e.Retryable {
					t.Fatalf("unexpected error %v", err)
				}
				failures++
				continue
			}
			if set.Validate(contracts.LessonContent, res.Raw) != nil {
				invalid++
			}
		}
		return failures, invalid
	}
	f1, i1 := count(1)
	f2, i2 := count(1)
	if f1 != f2 || i1 != i2 {
		t.Fatalf("not deterministic: %d/%d vs %d/%d", f1, i1, f2, i2)
	}
	// 1000 calls: expect ~200 failures and ~240 invalid (30% of the ~800 successes).
	if f1 < 150 || f1 > 250 {
		t.Errorf("failures %d, want ~200", f1)
	}
	if i1 < 190 || i1 > 290 {
		t.Errorf("invalid %d, want ~240", i1)
	}
}

func TestLatencyIsAppliedAndRespectsCancellation(t *testing.T) {
	p := New(Config{Seed: 1, Latency: 40 * time.Millisecond})
	start := time.Now()
	res, err := p.GenerateLesson(context.Background(), lessonReq(0, 0))
	if err != nil {
		t.Fatal(err)
	}
	if time.Since(start) < 40*time.Millisecond || res.Call.LatencyMs < 40 {
		t.Fatalf("latency not applied: %v, recorded %dms", time.Since(start), res.Call.LatencyMs)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	slow := New(Config{Seed: 1, Latency: time.Hour})
	if _, err := slow.GenerateLesson(ctx, lessonReq(0, 0)); err == nil {
		t.Fatal("cancelled call succeeded")
	}
}
