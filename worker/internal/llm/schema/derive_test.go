package schema

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

func parse(t *testing.T, s string) map[string]any {
	t.Helper()
	dec := json.NewDecoder(strings.NewReader(s))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		t.Fatal(err)
	}
	return m
}

func marshal(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

var strictish = Profile{
	Name:            "test",
	Keywords:        map[string]bool{"minItems": true, "description": true},
	UppercaseTypes:  true,
	EnumStringsOnly: true,
	AnyOf:           true,
}

func TestDropsUnsupportedKeywordsAndReportsThem(t *testing.T) {
	in := parse(t, `{"$schema":"x","$id":"y","type":"object","additionalProperties":false,
		"properties":{"a":{"type":"string","maxLength":5,"description":"d"}},"required":["a"]}`)

	out, changes, err := Derive(in, strictish)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"properties":{"a":{"description":"d","type":"STRING"}},"required":["a"],"type":"OBJECT"}`
	if got := marshal(t, out); got != want {
		t.Fatalf("derived\n got %s\nwant %s", got, want)
	}
	var got []string
	for _, c := range changes {
		got = append(got, c.String())
	}
	wantChanges := "dropped additionalProperties at /|dropped maxLength at /properties/a"
	if strings.Join(got, "|") != wantChanges {
		t.Fatalf("changes\n got %v\nwant %s", got, wantChanges)
	}
}

func TestRewritesConstAndIntegerEnums(t *testing.T) {
	in := parse(t, `{"type":"object","properties":{
		"kind":{"const":"heading"},
		"level":{"enum":[2,3]},
		"answer":{"const":1}}}`)

	out, changes, err := Derive(in, strictish)
	if err != nil {
		t.Fatal(err)
	}
	props := out["properties"].(map[string]any)
	if got := marshal(t, props["kind"]); got != `{"enum":["heading"]}` {
		t.Errorf("const string: %s", got)
	}
	if got := marshal(t, props["level"]); got != `{"maximum":3,"minimum":2,"type":"INTEGER"}` {
		t.Errorf("integer enum: %s", got)
	}
	if got := marshal(t, props["answer"]); got != `{"maximum":1,"minimum":1}` {
		t.Errorf("const number: %s", got)
	}
	if len(changes) != 3 {
		t.Errorf("want 3 changes, got %v", changes)
	}
}

const union = `{"type":"object","required":["type"],"properties":{"type":{"enum":["a","b"]}},
	"oneOf":[
		{"required":["type","x"],"properties":{"type":{"const":"a"},"x":{"type":"string"}}},
		{"required":["type","y"],"properties":{"type":{"const":"b"},"y":{"type":"integer"}}}]}`

func TestUnionBecomesAnyOfWithTheBaseMergedIntoEachBranch(t *testing.T) {
	out, _, err := Derive(parse(t, union), strictish)
	if err != nil {
		t.Fatal(err)
	}
	branches := out["anyOf"].([]any)
	if len(branches) != 2 {
		t.Fatalf("want 2 branches: %s", marshal(t, out))
	}
	want := `{"properties":{"type":{"enum":["a"]},"x":{"type":"STRING"}},"required":["type","x"],"type":"OBJECT"}`
	if got := marshal(t, branches[0]); got != want {
		t.Fatalf("branch 0\n got %s\nwant %s", got, want)
	}
}

func TestUnionIsFlattenedWhenAnyOfIsUnsupported(t *testing.T) {
	p := strictish
	p.AnyOf = false
	out, _, err := Derive(parse(t, union), p)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"properties":{"type":{"enum":["a","b"]},"x":{"type":"STRING"},"y":{"type":"INTEGER"}},"required":["type"],"type":"OBJECT"}`
	if got := marshal(t, out); got != want {
		t.Fatalf("flattened\n got %s\nwant %s", got, want)
	}
}

func TestPropertyOrderingFollowsRequiredThenName(t *testing.T) {
	p := strictish
	p.PropertyOrdering = true
	in := parse(t, `{"type":"object","required":["title","blocks"],
		"properties":{"blocks":{"type":"string"},"zeta":{"type":"string"},"alpha":{"type":"string"},"title":{"type":"string"}}}`)
	out, _, err := Derive(in, p)
	if err != nil {
		t.Fatal(err)
	}
	if got := marshal(t, out["propertyOrdering"]); got != `["title","blocks","alpha","zeta"]` {
		t.Fatalf("ordering %s", got)
	}
}

func TestRejectsRefs(t *testing.T) {
	if _, _, err := Derive(parse(t, `{"type":"object","properties":{"a":{"$ref":"#/x"}}}`), strictish); err == nil {
		t.Fatal("want error for $ref")
	}
}

func TestDoesNotModifyItsInput(t *testing.T) {
	in := parse(t, union)
	before := marshal(t, in)
	if _, _, err := Derive(in, strictish); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal([]byte(before), []byte(marshal(t, in))) {
		t.Fatal("input was modified")
	}
}

func TestTypedEnumsAddAStringType(t *testing.T) {
	p := strictish
	p.TypedEnums = true
	out, _, err := Derive(parse(t, `{"enum":["a","b"]}`), p)
	if err != nil {
		t.Fatal(err)
	}
	if got := marshal(t, out); got != `{"enum":["a","b"],"type":"STRING"}` {
		t.Fatalf("got %s", got)
	}
}

var strictMode = Profile{Name: "strict", Keywords: map[string]bool{"description": true}, AnyOf: true, Strict: true}

func TestStrictListsEveryPropertyAsRequiredAndMakesOptionalOnesNullable(t *testing.T) {
	in := parse(t, `{"type":"object","additionalProperties":false,"required":["b"],
		"properties":{
			"b":{"type":"string"},
			"a":{"type":"integer","minimum":1},
			"c":{"enum":["x","y"]},
			"d":{"oneOf":[{"type":"string"},{"type":"integer"}]},
			"e":{"type":"object","properties":{"f":{"type":"string"}}}}}`)

	out, changes, err := Derive(in, strictMode)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"additionalProperties":false,"properties":{` +
		`"a":{"type":["integer","null"]},` +
		`"b":{"type":"string"},` +
		`"c":{"enum":["x","y",null]},` +
		`"d":{"anyOf":[{"type":"string"},{"type":"integer"},{"type":"null"}]},` +
		`"e":{"additionalProperties":false,"properties":{"f":{"type":["string","null"]}},"required":["f"],"type":["object","null"]}},` +
		`"required":["b","a","c","d","e"],"type":"object"}`
	if got := marshal(t, out); got != want {
		t.Fatalf("derived\n got %s\nwant %s", got, want)
	}
	var got []string
	for _, c := range changes {
		got = append(got, c.String())
	}
	joined := strings.Join(got, "|")
	for _, w := range []string{
		"rewritten required at /properties/a: optional property listed as required and made nullable (strict mode)",
		"rewritten required at /properties/e/properties/f: optional property listed as required and made nullable (strict mode)",
		"dropped minimum at /properties/a",
	} {
		if !strings.Contains(joined, w) {
			t.Errorf("changes %v\nmissing %q", got, w)
		}
	}
	if strings.Contains(joined, "additionalProperties at /:") {
		t.Errorf("additionalProperties:false is already strict, but a change was reported: %v", got)
	}
}

func TestStrictClosesObjectsThatAllowedExtraProperties(t *testing.T) {
	in := parse(t, `{"type":"object","required":["a"],"properties":{"a":{"type":"string"}},"additionalProperties":true}`)
	out, changes, err := Derive(in, strictMode)
	if err != nil {
		t.Fatal(err)
	}
	if out["additionalProperties"] != false {
		t.Fatalf("additionalProperties = %v, want false", out["additionalProperties"])
	}
	if len(changes) != 1 || changes[0].String() != "rewritten additionalProperties at /: set to false (strict mode requires it)" {
		t.Fatalf("changes %v", changes)
	}
}
