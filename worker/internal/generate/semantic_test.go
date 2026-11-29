package generate

import (
	"strings"
	"testing"

	"github.com/Sourav108/text-to-learn/worker/internal/llm"
)

func TestCheckLessonAcceptsCaseAndSpacingDifferencesInTheTitle(t *testing.T) {
	var les Lesson
	les.Title = "  consumer   GROUPS "
	if p := checkLesson(les, "Consumer groups"); len(p) != 0 {
		t.Fatalf("problems: %v", p)
	}
}

func TestCheckLessonRejectsBlankCode(t *testing.T) {
	var les Lesson
	les.Title = "T"
	les.Blocks = append(les.Blocks, struct {
		Type string `json:"type"`
		Code string `json:"code"`
	}{Type: "code", Code: " \n\t"})
	if p := checkLesson(les, "T"); len(p) != 1 || !strings.Contains(p[0], "empty code block") {
		t.Fatalf("problems: %v", p)
	}
}

func TestCheckOutlineRejectsDuplicateLessonTitlesAcrossModules(t *testing.T) {
	var o Outline
	o.Modules = make([]struct {
		Title      string   `json:"title"`
		Objectives []string `json:"objectives"`
		VideoQuery string   `json:"videoQuery"`
		Lessons    []struct {
			Title string `json:"title"`
		} `json:"lessons"`
	}, 3)
	for m := range o.Modules {
		for _, t := range []string{"Intro", "Middle " + string(rune('a'+m)), "End " + string(rune('a'+m))} {
			o.Modules[m].Lessons = append(o.Modules[m].Lessons, struct {
				Title string `json:"title"`
			}{Title: t})
		}
	}
	c := llm.Constraints{Modules: llm.Range{Min: 3, Max: 6}, LessonsPerModule: llm.Range{Min: 3, Max: 5}}
	p := checkOutline(o, c)
	if len(p) != 2 || !strings.Contains(p[0], `"Intro" is duplicated`) {
		t.Fatalf("problems: %v", p)
	}
}
