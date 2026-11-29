package contracts

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// Dir is the repo's contracts directory, relative to this package.
const Dir = "../../../contracts"

func load(t *testing.T) *Set {
	t.Helper()
	set, err := Load(Dir)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	return set
}

// TestFixturesAgreeWithCI checks the Go validator judges the shared fixtures
// exactly as the Ajv check in CI does.
func TestFixturesAgreeWithCI(t *testing.T) {
	set := load(t)
	for _, contract := range required {
		stem := filepath.Join(Dir, "examples", filepath.Dir(contract),
			filepath.Base(contract[:len(contract)-len(".schema.json")]))
		for _, kind := range []string{"valid", "invalid"} {
			data, err := os.ReadFile(stem + "." + kind + ".json") //nolint:gosec // fixed repo fixture path
			if err != nil {
				t.Fatal(err)
			}
			err = set.Validate(contract, data)
			if kind == "valid" && err != nil {
				t.Errorf("%s valid fixture rejected: %v", contract, err)
			}
			if kind == "invalid" && err == nil {
				t.Errorf("%s invalid fixture accepted", contract)
			}
		}
	}
}

func TestValidateDistinguishesSyntaxFromSchema(t *testing.T) {
	set := load(t)

	var ve *ValidationError
	err := set.Validate(LessonContent, []byte(`{"title": "x", `))
	if !errors.As(err, &ve) || ve.Kind != Syntax {
		t.Fatalf("truncated JSON: got %v, want Syntax", err)
	}
	err = set.Validate(LessonContent, []byte(`{"title": "x"}`))
	if !errors.As(err, &ve) || ve.Kind != Schema {
		t.Fatalf("missing fields: got %v, want Schema", err)
	}
}

func TestLoadFailsFastWithoutContracts(t *testing.T) {
	if _, err := Load(t.TempDir()); err == nil {
		t.Fatal("Load on an empty dir succeeded")
	}
}

func TestRawReturnsIndependentCopies(t *testing.T) {
	set := load(t)
	a, _ := set.Raw(CourseOutline)
	a["title"] = "mutated"
	b, _ := set.Raw(CourseOutline)
	if b["title"] == "mutated" {
		t.Fatal("Raw returned a shared map")
	}
}
