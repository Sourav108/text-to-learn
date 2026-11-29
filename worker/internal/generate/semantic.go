package generate

import (
	"fmt"
	"strings"

	"github.com/Sourav108/text-to-learn/worker/internal/llm"
)

// Outline is the parsed form of a contract-valid course outline.
type Outline struct {
	Title       string `json:"title"`
	Description string `json:"description"`
	Modules     []struct {
		Title      string   `json:"title"`
		Objectives []string `json:"objectives"`
		VideoQuery string   `json:"videoQuery"`
		Lessons    []struct {
			Title string `json:"title"`
		} `json:"lessons"`
	} `json:"modules"`
}

// Lesson is the parsed form of contract-valid lesson content (only the fields
// semantic checks need).
type Lesson struct {
	Title  string `json:"title"`
	Blocks []struct {
		Type string `json:"type"`
		Code string `json:"code"`
	} `json:"blocks"`
	MCQs []struct {
		Options []string `json:"options"`
	} `json:"mcqs"`
}

func key(s string) string {
	return strings.ToLower(strings.Join(strings.Fields(s), " "))
}

// checkOutline applies rules the schema cannot express: the request's own
// bounds (the schema only knows the global 3–6 / 3–5) and unique lesson titles.
func checkOutline(o Outline, c llm.Constraints) []string {
	var problems []string
	if n := len(o.Modules); n < c.Modules.Min || n > c.Modules.Max {
		problems = append(problems, fmt.Sprintf("%d modules, want %d-%d", n, c.Modules.Min, c.Modules.Max))
	}
	seen := map[string]bool{}
	for m, mod := range o.Modules {
		if n := len(mod.Lessons); n < c.LessonsPerModule.Min || n > c.LessonsPerModule.Max {
			problems = append(problems, fmt.Sprintf("module %d has %d lessons, want %d-%d", m+1, n, c.LessonsPerModule.Min, c.LessonsPerModule.Max))
		}
		for l, les := range mod.Lessons {
			k := key(les.Title)
			if seen[k] {
				problems = append(problems, fmt.Sprintf("lesson %d.%d title %q is duplicated", m+1, l+1, les.Title))
			}
			seen[k] = true
		}
	}
	return problems
}

// checkLesson: title matches the requested title (case and whitespace
// insensitive), MCQ options are distinct, code blocks are not blank.
func checkLesson(les Lesson, wantTitle string) []string {
	var problems []string
	if key(les.Title) != key(wantTitle) {
		problems = append(problems, fmt.Sprintf("title %q does not match requested %q", les.Title, wantTitle))
	}
	for q, mcq := range les.MCQs {
		seen := map[string]bool{}
		for _, opt := range mcq.Options {
			k := key(opt)
			if seen[k] {
				problems = append(problems, fmt.Sprintf("mcq %d has duplicate option %q", q+1, opt))
			}
			seen[k] = true
		}
	}
	for b, block := range les.Blocks {
		if block.Type == "code" && strings.TrimSpace(block.Code) == "" {
			problems = append(problems, fmt.Sprintf("block %d is an empty code block", b+1))
		}
	}
	return problems
}
