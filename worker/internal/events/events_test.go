package events

import (
	"errors"
	"regexp"
	"testing"
)

var uuidV7 = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

func TestNewUUIDv7IsVersion7AndTimeOrdered(t *testing.T) {
	prev := ""
	for i := 0; i < 1000; i++ {
		id := NewUUIDv7()
		if !uuidV7.MatchString(id) {
			t.Fatalf("not a UUIDv7: %s", id)
		}
		// The first 48 bits are Unix milliseconds, so ids never go backwards
		// across milliseconds (the 12-char prefix is the timestamp).
		if prev != "" && id[:13] < prev[:13] {
			t.Fatalf("%s sorts before %s", id, prev)
		}
		prev = id
	}
}

func TestPeekReadsTheVersionBeforeAnythingElse(t *testing.T) {
	for name, value := range map[string]string{
		"not json":       `not json`,
		"array":          `[1]`,
		"no version":     `{"type":"course.requested"}`,
		"string version": `{"schemaVersion":"1"}`,
		"float version":  `{"schemaVersion":1.5}`,
	} {
		if _, err := Peek([]byte(value)); !errors.Is(err, ErrNoVersion) {
			t.Errorf("%s: err = %v, want ErrNoVersion", name, err)
		}
	}
	// A readable version is returned even when other fields are malformed,
	// so the unknown-version rule applies first.
	env, err := Peek([]byte(`{"schemaVersion":99,"attempt":"x"}`))
	if err == nil || errors.Is(err, ErrNoVersion) || env.SchemaVersion != 99 {
		t.Fatalf("env=%+v err=%v", env, err)
	}
	env, err = Peek([]byte(`{"schemaVersion":1,"type":"course.requested","jobId":"j","attempt":2}`))
	if err != nil || env.SchemaVersion != 1 || env.Type != "course.requested" || env.JobID != "j" || env.Attempt != 2 {
		t.Fatalf("env=%+v err=%v", env, err)
	}
	if !Supported(1) || Supported(2) || Supported(99) {
		t.Fatal("supported versions")
	}
}
