// Package contracts loads the shared JSON Schemas from contracts/ and validates
// documents against them. Nothing here is hand-copied: the worker reads the
// repo's (or the image's) contracts directory at startup and fails fast if a
// schema is missing or does not compile.
package contracts

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

// Names of the schemas the worker uses, relative to the contracts directory.
const (
	CourseOutline    = "llm/course-outline.schema.json"
	LessonContent    = "llm/lesson-content.schema.json"
	GenerateRequest  = "http/generate-request.schema.json"
	GenerateResponse = "http/generate-response.schema.json"
	GenerateError    = "http/generate-error.schema.json"
	CourseRequested  = "events/course.requested.schema.json"
	CourseOutlined   = "events/course.outlined.schema.json"
	LessonRequested  = "events/lesson.requested.schema.json"
	LessonCompleted  = "events/lesson.completed.schema.json"
)

var required = []string{
	CourseOutline, LessonContent, GenerateRequest, GenerateResponse, GenerateError,
	CourseRequested, CourseOutlined, LessonRequested, LessonCompleted,
}

// ForEvent returns the contract of an event type ("course.requested", ...),
// or "" if the type is unknown.
func ForEvent(eventType string) string {
	switch eventType {
	case "course.requested":
		return CourseRequested
	case "course.outlined":
		return CourseOutlined
	case "lesson.requested":
		return LessonRequested
	case "lesson.completed":
		return LessonCompleted
	}
	return ""
}

// Set holds the compiled schemas and the raw schema documents (used for
// provider schema derivation).
type Set struct {
	compiled map[string]*jsonschema.Schema
	raw      map[string]map[string]any
}

// Kind tells why a document was rejected.
type Kind int

const (
	// Syntax means the document is not JSON.
	Syntax Kind = iota + 1
	// Schema means the document is JSON but violates the contract.
	Schema
)

// ValidationError reports a rejected document.
type ValidationError struct {
	Kind     Kind
	Contract string
	Detail   string
}

func (e *ValidationError) Error() string {
	kind := "schema"
	if e.Kind == Syntax {
		kind = "syntax"
	}
	return fmt.Sprintf("%s violates %s (%s): %s", "document", e.Contract, kind, e.Detail)
}

// Load reads every *.schema.json under dir/{llm,events,http}, registers them
// by their $id so cross-file $refs resolve, and compiles the ones the worker needs.
func Load(dir string) (*Set, error) {
	c := jsonschema.NewCompiler()
	c.AssertFormat()

	idByName := map[string]string{}
	raw := map[string]map[string]any{}
	for _, sub := range []string{"llm", "events", "http"} {
		root := filepath.Join(dir, sub)
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() || !strings.HasSuffix(path, ".schema.json") {
				return nil
			}
			data, err := os.ReadFile(path) //nolint:gosec // path comes from walking the configured contracts dir
			if err != nil {
				return err
			}
			doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(data))
			if err != nil {
				return fmt.Errorf("%s: %w", path, err)
			}
			obj, ok := doc.(map[string]any)
			if !ok {
				return fmt.Errorf("%s: schema is not an object", path)
			}
			id, _ := obj["$id"].(string)
			if id == "" {
				return fmt.Errorf("%s: schema has no $id", path)
			}
			if err := c.AddResource(id, doc); err != nil {
				return fmt.Errorf("%s: %w", path, err)
			}
			rel, err := filepath.Rel(dir, path)
			if err != nil {
				return err
			}
			name := filepath.ToSlash(rel)
			idByName[name] = id

			var plain map[string]any
			dec := json.NewDecoder(bytes.NewReader(data))
			dec.UseNumber()
			if err := dec.Decode(&plain); err != nil {
				return fmt.Errorf("%s: %w", path, err)
			}
			raw[name] = plain
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("loading contracts from %s: %w", root, err)
		}
	}

	set := &Set{compiled: map[string]*jsonschema.Schema{}, raw: raw}
	for _, name := range required {
		id, ok := idByName[name]
		if !ok {
			return nil, fmt.Errorf("contract %s not found under %s", name, dir)
		}
		s, err := c.Compile(id)
		if err != nil {
			return nil, fmt.Errorf("compiling %s: %w", name, err)
		}
		set.compiled[name] = s
	}
	return set, nil
}

// Validate checks raw JSON bytes against a contract.
func (s *Set) Validate(contract string, data []byte) error {
	schema, ok := s.compiled[contract]
	if !ok {
		return fmt.Errorf("unknown contract %q", contract)
	}
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(data))
	if err != nil {
		return &ValidationError{Kind: Syntax, Contract: contract, Detail: err.Error()}
	}
	if err := schema.Validate(doc); err != nil {
		var ve *jsonschema.ValidationError
		if errors.As(err, &ve) {
			return &ValidationError{Kind: Schema, Contract: contract, Detail: summarize(ve)}
		}
		return &ValidationError{Kind: Schema, Contract: contract, Detail: err.Error()}
	}
	return nil
}

// Raw returns a deep copy of a schema document as decoded JSON (numbers as json.Number).
func (s *Set) Raw(contract string) (map[string]any, error) {
	doc, ok := s.raw[contract]
	if !ok {
		return nil, fmt.Errorf("unknown contract %q", contract)
	}
	data, err := json.Marshal(doc)
	if err != nil {
		return nil, err
	}
	var out map[string]any
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := dec.Decode(&out); err != nil {
		return nil, err
	}
	return out, nil
}

// summarize flattens a validation error tree into a short, one-line message
// listing the leaf failures (at most five).
func summarize(ve *jsonschema.ValidationError) string {
	var leaves []string
	var walk func(e *jsonschema.ValidationError)
	walk = func(e *jsonschema.ValidationError) {
		if len(e.Causes) == 0 {
			loc := "/" + strings.Join(e.InstanceLocation, "/")
			leaves = append(leaves, fmt.Sprintf("%s: %v", loc, e.ErrorKind))
			return
		}
		for _, c := range e.Causes {
			walk(c)
		}
	}
	walk(ve)
	if len(leaves) > 5 {
		leaves = append(leaves[:5], fmt.Sprintf("(+%d more)", len(leaves)-5))
	}
	return strings.Join(leaves, "; ")
}
