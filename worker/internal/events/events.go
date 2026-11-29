// Package events builds and parses Kafka event envelopes
// (contracts/events/envelope.schema.json). Consumers check schemaVersion
// before validating a payload: an unknown version can never be processed by
// this code, so it is dead-lettered without a retry.
package events

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"
)

// Topics, as declared in deploy/kafka/topics.txt.
const (
	TopicCourseRequested = "course.requested"
	TopicCourseOutlined  = "course.outlined"
	TopicLessonRequested = "lesson.requested"
	TopicLessonCompleted = "lesson.completed"
)

// DLQ returns a consumed topic's dead-letter topic.
func DLQ(topic string) string { return topic + ".dlq" }

// SchemaVersion is the envelope version this worker produces.
const SchemaVersion = 1

// supported lists the envelope versions this worker can consume.
var supported = map[int]bool{1: true}

// Supported reports whether this worker can consume version v.
func Supported(v int) bool { return supported[v] }

// SupportedVersions lists the consumable versions, for logs.
func SupportedVersions() []int { return []int{1} }

// Envelope is every event's outer layer. Payload stays raw until the event
// has passed the version check and its contract.
type Envelope struct {
	EventID       string          `json:"eventId"`
	Type          string          `json:"type"`
	SchemaVersion int             `json:"schemaVersion"`
	OccurredAt    string          `json:"occurredAt"`
	JobID         string          `json:"jobId"`
	CourseID      string          `json:"courseId"`
	Attempt       int             `json:"attempt"`
	Payload       json.RawMessage `json:"payload"`
}

// ErrNoVersion means the record is not an envelope with an integer schemaVersion.
var ErrNoVersion = errors.New("not an event envelope with an integer schemaVersion")

// Peek reads just enough of a record to route it: its type and version.
// It fails with ErrNoVersion for anything that is not a JSON object with an
// integer schemaVersion; other envelope fields are checked by the contract.
func Peek(value []byte) (Envelope, error) {
	var probe struct {
		SchemaVersion json.RawMessage `json:"schemaVersion"`
	}
	if err := json.Unmarshal(value, &probe); err != nil || len(probe.SchemaVersion) == 0 {
		return Envelope{}, ErrNoVersion
	}
	// A JSON integer literal only: not a string, not a fraction.
	v, err := strconv.ParseInt(string(probe.SchemaVersion), 10, 32)
	if err != nil {
		return Envelope{}, ErrNoVersion
	}
	var env Envelope
	if err := json.Unmarshal(value, &env); err != nil {
		// Version is readable but other fields have the wrong types: keep
		// the version so the caller can still apply the version rule first.
		return Envelope{SchemaVersion: int(v)}, fmt.Errorf("envelope: %w", err)
	}
	return env, nil
}

// New builds a version-1 envelope around payload.
func New(eventType, jobID, courseID string, attempt int, payload any) ([]byte, error) {
	p, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	return json.Marshal(Envelope{
		EventID:       NewUUIDv7(),
		Type:          eventType,
		SchemaVersion: SchemaVersion,
		OccurredAt:    time.Now().UTC().Format("2006-01-02T15:04:05.000Z07:00"),
		JobID:         jobID,
		CourseID:      courseID,
		Attempt:       attempt,
		Payload:       p,
	})
}

// NewUUIDv7 returns a time-ordered UUID (RFC 9562 version 7).
func NewUUIDv7() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	ms := uint64(time.Now().UnixMilli()) //nolint:gosec // Unix milliseconds are positive
	var ts [8]byte
	binary.BigEndian.PutUint64(ts[:], ms<<16)
	copy(b[:6], ts[:6])
	b[6] = 0x70 | (b[6] & 0x0F)
	b[8] = 0x80 | (b[8] & 0x3F)
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// Range is an inclusive bound.
type Range struct {
	Min int `json:"min"`
	Max int `json:"max"`
}

// CourseRequested is the course.requested payload.
type CourseRequested struct {
	Topic         string `json:"topic"`
	TopicNorm     string `json:"topicNorm"`
	PromptVersion int    `json:"promptVersion"`
	Constraints   struct {
		Modules          Range `json:"modules"`
		LessonsPerModule Range `json:"lessonsPerModule"`
	} `json:"constraints"`
}

// Error is an event's error object.
type Error struct {
	Class   string `json:"class"`
	Message string `json:"message"`
}

// CourseOutlined is the course.outlined payload. Outline is set when Status
// is OK, Error when FAILED. Usage is the worker's per-call usage, as JSON.
type CourseOutlined struct {
	Status  string          `json:"status"`
	Outline json.RawMessage `json:"outline,omitempty"`
	Usage   any             `json:"usage"`
	Error   *Error          `json:"error,omitempty"`
}

// LessonRequested is the lesson.requested payload.
type LessonRequested struct {
	LessonID            string   `json:"lessonId"`
	CourseTitle         string   `json:"courseTitle"`
	ModuleTitle         string   `json:"moduleTitle"`
	ModuleObjectives    []string `json:"moduleObjectives"`
	LessonTitle         string   `json:"lessonTitle"`
	SiblingLessonTitles []string `json:"siblingLessonTitles"`
	PromptVersion       int      `json:"promptVersion"`
	IsRegeneration      bool     `json:"isRegeneration"`
	Revision            int      `json:"revision"`
}

// ContentSchemaVersion is the version of contracts/llm/lesson-content that
// lesson.completed content follows.
const ContentSchemaVersion = 1

// LessonCompleted is the lesson.completed payload. Content is set when
// Status is SUCCEEDED, Error when FAILED.
type LessonCompleted struct {
	LessonID             string          `json:"lessonId"`
	Revision             int             `json:"revision"`
	Status               string          `json:"status"`
	Content              json.RawMessage `json:"content,omitempty"`
	ContentSchemaVersion int             `json:"contentSchemaVersion"`
	Usage                any             `json:"usage"`
	Error                *Error          `json:"error,omitempty"`
}
