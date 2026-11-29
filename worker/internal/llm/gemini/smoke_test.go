//go:build smoke

package gemini

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/Sourav108/text-to-learn/worker/internal/config"
	"github.com/Sourav108/text-to-learn/worker/internal/contracts"
	"github.com/Sourav108/text-to-learn/worker/internal/llm"
)

// TestGeminiSmoke calls the real Gemini API: one outline and one lesson, each
// validated against the full contract. It only builds with -tags smoke and is
// run by the manual provider-smoke workflow, never in PR CI.
func TestGeminiSmoke(t *testing.T) {
	key, model := os.Getenv("GEMINI_API_KEY"), os.Getenv("GEMINI_MODEL")
	if key == "" {
		t.Skip("GEMINI_API_KEY is required")
	}
	if model == "" {
		model = config.DefaultGeminiModel
	}
	s := set(t)
	p, changes, err := New(Config{APIKey: key, Model: model}, s)
	if err != nil {
		t.Fatal(err)
	}
	for name, ch := range changes {
		for _, c := range ch {
			t.Logf("%s: %s", name, c)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	out, err := p.GenerateOutline(ctx, llm.OutlineRequest{
		Topic: "Binary search", TopicNorm: "binary search", PromptVersion: 1,
		Constraints: llm.Constraints{Modules: llm.Range{Min: 3, Max: 4}, LessonsPerModule: llm.Range{Min: 3, Max: 3}},
	})
	if err != nil {
		t.Fatalf("outline call: %v", err)
	}
	t.Logf("outline: %+v", out.Call)
	if err := s.Validate(contracts.CourseOutline, out.Raw); err != nil {
		t.Fatalf("outline failed the full contract: %v\n%s", err, out.Raw)
	}

	les, err := p.GenerateLesson(ctx, llm.LessonRequest{
		TopicNorm: "binary search", PromptVersion: 1, CourseTitle: "Binary search",
		ModuleTitle: "Foundations", ModuleObjectives: []string{"Explain how binary search halves the search space"},
		LessonTitle: "Why sorted input matters",
	})
	if err != nil {
		t.Fatalf("lesson call: %v", err)
	}
	t.Logf("lesson: %+v", les.Call)
	if err := s.Validate(contracts.LessonContent, les.Raw); err != nil {
		t.Fatalf("lesson failed the full contract: %v\n%s", err, les.Raw)
	}
}
