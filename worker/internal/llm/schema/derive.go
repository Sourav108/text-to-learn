// Package schema derives a provider's accepted subset of a contract schema.
//
// contracts/llm/*.schema.json is the single source of truth. Each provider
// adapter declares a Profile (what its structured-output mode accepts), and
// Derive turns the contract into a schema that provider will take: supported
// keywords are kept, known equivalents are rewritten, everything else is
// dropped. Every rewrite and drop is reported as a Change, so the gap between
// what the provider enforces and what the contract demands is visible. The
// full contract still validates every response; a derived schema only raises
// the first-try validity rate.
package schema

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

// Profile describes what a provider's structured-output schema accepts.
type Profile struct {
	Name string
	// Keywords kept as-is (besides type, properties, items, required, enum,
	// which Derive always handles itself).
	Keywords map[string]bool
	// UppercaseTypes writes "STRING" instead of "string" (Gemini's REST enum).
	UppercaseTypes bool
	// EnumStringsOnly: enum and const may only hold strings.
	EnumStringsOnly bool
	// AnyOf: unions are supported as anyOf. Without it, discriminated unions
	// are flattened into one object.
	AnyOf bool
	// TypedEnums gives an enum without a type an explicit type: string for
	// string enums, integer for integer ones (Gemini rejects untyped enums;
	// strict mode is safest with every node typed).
	TypedEnums bool
	// PropertyOrdering adds a propertyOrdering list (required properties in
	// contract order, then the rest sorted), which Gemini uses to order output.
	PropertyOrdering bool
	// Strict is OpenAI-style strict mode (Groq's constrained decoding): every
	// object lists all its properties in required, optional ones made
	// nullable, and has additionalProperties: false. A provider using it must
	// drop the nulls it then returns for optional fields before validation.
	Strict bool
}

// Change records one keyword that was rewritten or dropped.
type Change struct {
	Path    string `json:"path"`
	Keyword string `json:"keyword"`
	Action  string `json:"action"` // "rewritten" or "dropped"
	Detail  string `json:"detail,omitempty"`
}

func (c Change) String() string {
	s := fmt.Sprintf("%s %s at %s", c.Action, c.Keyword, c.Path)
	if c.Detail != "" {
		s += ": " + c.Detail
	}
	return s
}

// metadata keywords are removed without a Change: they never constrain output.
var metadata = map[string]bool{"$schema": true, "$id": true, "$comment": true}

type deriver struct {
	p       Profile
	changes []Change
}

// Derive returns the provider schema for a self-contained contract schema
// ($ref is not supported: contracts/llm schemas are self-contained by design).
// The input is not modified.
func Derive(contract map[string]any, p Profile) (map[string]any, []Change, error) {
	d := &deriver{p: p}
	out, err := d.node(contract, "")
	if err != nil {
		return nil, nil, err
	}
	sort.SliceStable(d.changes, func(i, j int) bool { return d.changes[i].Path < d.changes[j].Path })
	return out, d.changes, nil
}

func (d *deriver) record(path, keyword, action, detail string) {
	d.changes = append(d.changes, Change{Path: orRoot(path), Keyword: keyword, Action: action, Detail: detail})
}

func orRoot(path string) string {
	if path == "" {
		return "/"
	}
	return path
}

func (d *deriver) node(in map[string]any, path string) (map[string]any, error) {
	if _, ok := in["$ref"]; ok {
		return nil, fmt.Errorf("%s: $ref is not supported; contract schemas must be self-contained", orRoot(path))
	}
	if branches, ok := in["oneOf"].([]any); ok {
		return d.union(in, branches, path)
	}

	out := map[string]any{}
	keys := make([]string, 0, len(in))
	for k := range in {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	for _, k := range keys {
		v := in[k]
		at := path + "/" + k
		switch {
		case metadata[k]:
			continue
		case k == "type":
			out["type"] = d.typeName(v)
		case k == "properties":
			props, ok := v.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("%s: properties is not an object", at)
			}
			derived := map[string]any{}
			for name, child := range props {
				cm, ok := child.(map[string]any)
				if !ok {
					return nil, fmt.Errorf("%s/%s: not a schema object", at, name)
				}
				dc, err := d.node(cm, at+"/"+name)
				if err != nil {
					return nil, err
				}
				derived[name] = dc
			}
			out["properties"] = derived
		case k == "items":
			im, ok := v.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("%s: items is not a schema object", at)
			}
			di, err := d.node(im, at)
			if err != nil {
				return nil, err
			}
			out["items"] = di
		case k == "required":
			out["required"] = v
		case k == "additionalProperties" && d.p.Strict:
			if v != false {
				d.record(path, k, "rewritten", "set to false (strict mode requires it)")
			}
		case k == "const":
			d.constant(out, v, at)
		case k == "enum":
			d.enum(out, v, at)
		case d.p.Keywords[k]:
			out[k] = v
		default:
			d.record(path, k, "dropped", "")
		}
	}

	if d.p.TypedEnums {
		if values, ok := out["enum"].([]any); ok {
			if _, typed := out["type"]; !typed {
				if allStrings(values) {
					out["type"] = d.typeName("string")
				} else if _, _, ints := integerBounds(values); ints {
					out["type"] = d.typeName("integer")
				}
			}
		}
	}
	if d.p.Strict {
		if props, ok := out["properties"].(map[string]any); ok {
			d.strict(out, props, path)
		}
	}
	if d.p.PropertyOrdering {
		if props, ok := out["properties"].(map[string]any); ok {
			out["propertyOrdering"] = ordering(props, out["required"])
		}
	}
	return out, nil
}

// strict lists every property in required (optional ones become nullable)
// and closes the object.
func (d *deriver) strict(out, props map[string]any, path string) {
	required := map[string]bool{}
	if req, ok := out["required"].([]any); ok {
		for _, r := range req {
			if name, ok := r.(string); ok {
				required[name] = true
			}
		}
	}
	var optional []string
	for name := range props {
		if !required[name] {
			optional = append(optional, name)
		}
	}
	sort.Strings(optional)
	for _, name := range optional {
		child, _ := props[name].(map[string]any)
		props[name] = nullable(child)
		d.record(path+"/properties/"+name, "required", "rewritten",
			"optional property listed as required and made nullable (strict mode)")
	}
	out["required"] = ordering(props, out["required"])
	out["additionalProperties"] = false
}

// nullable returns a copy of s that also accepts null.
func nullable(s map[string]any) map[string]any {
	out := map[string]any{}
	for k, v := range s {
		out[k] = v
	}
	if branches, ok := out["anyOf"].([]any); ok {
		out["anyOf"] = append(append([]any{}, branches...), map[string]any{"type": "null"})
		return out
	}
	switch t := out["type"].(type) {
	case string:
		out["type"] = []any{t, "null"}
	case []any:
		if !containsValue(t, "null") {
			out["type"] = append(append([]any{}, t...), "null")
		}
	}
	if values, ok := out["enum"].([]any); ok && !containsValue(values, nil) {
		out["enum"] = append(append([]any{}, values...), nil)
	}
	return out
}

func containsValue(list []any, v any) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}
	return false
}

func (d *deriver) typeName(v any) any {
	s, ok := v.(string)
	if !ok || !d.p.UppercaseTypes {
		return v
	}
	return strings.ToUpper(s)
}

func (d *deriver) constant(out map[string]any, v any, at string) {
	parent, keyword := splitPath(at)
	if _, isString := v.(string); isString || !d.p.EnumStringsOnly {
		out["enum"] = []any{v}
		d.record(parent, keyword, "rewritten", "as a one-value enum")
		return
	}
	if n, ok := v.(json.Number); ok {
		out["minimum"], out["maximum"] = n, n
		d.record(parent, keyword, "rewritten", "as minimum = maximum")
		return
	}
	d.record(parent, keyword, "dropped", "non-string const not supported")
}

func (d *deriver) enum(out map[string]any, v any, at string) {
	parent, keyword := splitPath(at)
	values, ok := v.([]any)
	if !ok {
		d.record(parent, keyword, "dropped", "enum is not an array")
		return
	}
	if !d.p.EnumStringsOnly || allStrings(values) {
		out["enum"] = values
		return
	}
	lo, hi, ok := integerBounds(values)
	if !ok {
		d.record(parent, keyword, "dropped", "non-string enum not supported")
		return
	}
	out["type"] = d.typeName("integer")
	out["minimum"], out["maximum"] = lo, hi
	d.record(parent, keyword, "rewritten", fmt.Sprintf("integer enum as range %s..%s (loosened)", lo, hi))
}

// union handles oneOf. Keywords beside oneOf (e.g. a shared type/properties
// base) are merged into every branch first.
func (d *deriver) union(in map[string]any, branches []any, path string) (map[string]any, error) {
	base := map[string]any{}
	for k, v := range in {
		if k != "oneOf" {
			base[k] = v
		}
	}
	merged := make([]map[string]any, 0, len(branches))
	for i, b := range branches {
		bm, ok := b.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("%s/oneOf/%d: not a schema object", orRoot(path), i)
		}
		merged = append(merged, mergeSchemas(base, bm))
	}

	if d.p.AnyOf {
		d.record(path, "oneOf", "rewritten", "as anyOf (branches may overlap)")
		out := make([]any, 0, len(merged))
		for i, m := range merged {
			dm, err := d.node(m, fmt.Sprintf("%s/oneOf/%d", path, i))
			if err != nil {
				return nil, err
			}
			out = append(out, dm)
		}
		return map[string]any{"anyOf": out}, nil
	}

	d.record(path, "oneOf", "rewritten", "flattened into one object; branch fields optional")
	return d.node(flatten(merged), path)
}

// mergeSchemas overlays a branch on a base: properties are unioned (branch
// wins), required lists are unioned in order, other keywords come from the
// branch when both have them.
func mergeSchemas(base, branch map[string]any) map[string]any {
	out := map[string]any{}
	for k, v := range base {
		out[k] = v
	}
	for k, v := range branch {
		switch k {
		case "properties":
			props := map[string]any{}
			if bp, ok := base["properties"].(map[string]any); ok {
				for n, s := range bp {
					props[n] = s
				}
			}
			if vp, ok := v.(map[string]any); ok {
				for n, s := range vp {
					props[n] = s
				}
			}
			out["properties"] = props
		case "required":
			out["required"] = unionList(base["required"], v)
		default:
			out[k] = v
		}
	}
	return out
}

// flatten collapses object branches into one object: all properties, a
// property's enum values unioned across branches, and only the fields
// required by every branch kept as required.
func flatten(branches []map[string]any) map[string]any {
	props := map[string]any{}
	var required []any
	for i, b := range branches {
		bp, _ := b["properties"].(map[string]any)
		for name, s := range bp {
			sm, _ := s.(map[string]any)
			if prev, ok := props[name].(map[string]any); ok {
				props[name] = unionEnums(prev, sm)
			} else {
				props[name] = sm
			}
		}
		if i == 0 {
			required, _ = b["required"].([]any)
		} else {
			required = intersect(required, b["required"])
		}
	}
	out := map[string]any{"type": "object", "properties": props}
	if len(required) > 0 {
		out["required"] = required
	}
	return out
}

func unionEnums(a, b map[string]any) map[string]any {
	values := enumValues(a)
	values = append(values, enumValues(b)...)
	if len(values) == 0 {
		return a
	}
	out := map[string]any{}
	for k, v := range a {
		if k != "const" {
			out[k] = v
		}
	}
	out["enum"] = unionList(values, nil)
	return out
}

func enumValues(s map[string]any) []any {
	if c, ok := s["const"]; ok {
		return []any{c}
	}
	if e, ok := s["enum"].([]any); ok {
		return e
	}
	return nil
}

func unionList(a, b any) []any {
	var out []any
	seen := map[string]bool{}
	for _, list := range []any{a, b} {
		items, _ := list.([]any)
		for _, it := range items {
			key := fmt.Sprint(it)
			if !seen[key] {
				seen[key] = true
				out = append(out, it)
			}
		}
	}
	return out
}

func intersect(a []any, b any) []any {
	bs := map[string]bool{}
	items, _ := b.([]any)
	for _, it := range items {
		bs[fmt.Sprint(it)] = true
	}
	var out []any
	for _, it := range a {
		if bs[fmt.Sprint(it)] {
			out = append(out, it)
		}
	}
	return out
}

func ordering(props map[string]any, required any) []any {
	var out []any
	seen := map[string]bool{}
	if req, ok := required.([]any); ok {
		for _, r := range req {
			if name, ok := r.(string); ok {
				if _, exists := props[name]; exists && !seen[name] {
					out = append(out, name)
					seen[name] = true
				}
			}
		}
	}
	var rest []string
	for name := range props {
		if !seen[name] {
			rest = append(rest, name)
		}
	}
	sort.Strings(rest)
	for _, name := range rest {
		out = append(out, name)
	}
	return out
}

func allStrings(values []any) bool {
	for _, v := range values {
		if _, ok := v.(string); !ok {
			return false
		}
	}
	return true
}

func integerBounds(values []any) (json.Number, json.Number, bool) {
	var lo, hi int64
	for i, v := range values {
		n, ok := v.(json.Number)
		if !ok {
			return "", "", false
		}
		x, err := n.Int64()
		if err != nil {
			return "", "", false
		}
		if i == 0 || x < lo {
			lo = x
		}
		if i == 0 || x > hi {
			hi = x
		}
	}
	return json.Number(fmt.Sprint(lo)), json.Number(fmt.Sprint(hi)), len(values) > 0
}

func splitPath(at string) (parent, keyword string) {
	i := strings.LastIndex(at, "/")
	return at[:i], at[i+1:]
}
