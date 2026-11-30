package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Sourav108/text-to-learn/worker/internal/contracts"
	"github.com/Sourav108/text-to-learn/worker/internal/events"
	"github.com/Sourav108/text-to-learn/worker/internal/generate"
	"github.com/Sourav108/text-to-learn/worker/internal/llm"
	"github.com/Sourav108/text-to-learn/worker/internal/llm/fake"
)

const group = "ttl-worker"

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

func contractSet(t *testing.T) *contracts.Set {
	t.Helper()
	s, err := contracts.Load("../../../contracts")
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// newCluster starts an in-process Kafka with the topics the worker uses
// (partitions as in deploy/kafka/topics.txt).
func newCluster(t *testing.T) string {
	t.Helper()
	c, err := kfake.NewCluster(kfake.NumBrokers(1),
		kfake.SeedTopics(3, events.TopicCourseRequested, events.TopicCourseOutlined),
		kfake.SeedTopics(12, events.TopicLessonRequested),
		kfake.SeedTopics(6, events.TopicLessonCompleted),
		kfake.SeedTopics(1, events.DLQ(events.TopicCourseRequested), events.DLQ(events.TopicLessonRequested)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c.ListenAddrs()[0]
}

// start creates a consumer and runs it until the test ends.
func start(t *testing.T, broker string, gen Generator, concurrency int) *Consumer {
	t.Helper()
	return startWith(t, broker, gen, concurrency, nil)
}

func startWith(t *testing.T, broker string, gen Generator, concurrency int, m DLQMetrics) *Consumer {
	t.Helper()
	c, err := New(Config{
		Brokers: []string{broker}, Group: group, Concurrency: concurrency, TaskTimeout: 10 * time.Second,
		Provider: "fake", WorkerVersion: "test", Metrics: m,
	}, contractSet(t), gen, quiet)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run: %v", err)
		}
		c.Close()
	})
	return c
}

// fastRetry is three attempts with millisecond pauses.
var fastRetry = generate.WithRetry(generate.RetryPolicy{MaxAttempts: 3, BaseDelay: time.Millisecond, MaxDelay: 2 * time.Millisecond})

type dlqCount struct {
	mu sync.Mutex
	n  map[string]int
}

func (d *dlqCount) DeadLettered(topic, class string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.n == nil {
		d.n = map[string]int{}
	}
	d.n[topic+"/"+class]++
}

func (d *dlqCount) get(key string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.n[key]
}

// assertDLQCopy checks that dead is task's DLQ copy, after attempts attempts
// that failed with class.
func assertDLQCopy(t *testing.T, dead, task *kgo.Record, class string, attempts int) {
	t.Helper()
	if string(dead.Value) != string(task.Value) || string(dead.Key) != string(task.Key) {
		t.Fatalf("DLQ record is not a copy of the task: key %q", dead.Key)
	}
	want := map[string]string{
		"error_class": class, "attempts": strconv.Itoa(attempts), "provider": "fake", "worker_version": "test",
		"source_topic": task.Topic, "source_partition": strconv.Itoa(int(task.Partition)),
		"source_offset": strconv.FormatInt(task.Offset, 10),
	}
	for k, v := range want {
		if got := header(dead, k); got != v {
			t.Errorf("header %s = %q, want %q", k, got, v)
		}
	}
	if header(dead, "error_message") == "" {
		t.Error("no error_message")
	}
	if _, err := time.Parse(time.RFC3339Nano, header(dead, "first_failed_at")); err != nil {
		t.Errorf("first_failed_at: %v", err)
	}
}

func awaitReady(t *testing.T, c *Consumer) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if c.Ready() == nil {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("consumer never joined: %v", c.Ready())
}

func client(t *testing.T, broker string) *kgo.Client {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(broker))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return cl
}

// fixture returns an event fixture with fresh ids, changed by edit.
func fixture(t *testing.T, name string, edit func(m map[string]any)) (value []byte, jobID, courseID string) {
	t.Helper()
	b, err := os.ReadFile("../../../contracts/examples/events/" + name + ".valid.json") //nolint:gosec // fixed test fixture names
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	jobID, courseID = events.NewUUIDv7(), events.NewUUIDv7()
	m["eventId"], m["jobId"], m["courseId"] = events.NewUUIDv7(), jobID, courseID
	if edit != nil {
		edit(m)
	}
	value, err = json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return value, jobID, courseID
}

// requested returns the course.requested fixture with fresh ids.
func requested(t *testing.T) (value []byte, jobID, courseID string) {
	t.Helper()
	return fixture(t, events.TopicCourseRequested, nil)
}

// lessonRequested returns the lesson.requested fixture with fresh ids.
func lessonRequested(t *testing.T) (value []byte, jobID, courseID, lessonID string) {
	t.Helper()
	lessonID = events.NewUUIDv7()
	value, jobID, courseID = fixture(t, events.TopicLessonRequested, func(m map[string]any) {
		m["payload"].(map[string]any)["lessonId"] = lessonID
	})
	return value, jobID, courseID, lessonID
}

func produce(t *testing.T, cl *kgo.Client, key string, value []byte) *kgo.Record {
	t.Helper()
	return produceTo(t, cl, events.TopicCourseRequested, key, value)
}

func produceTo(t *testing.T, cl *kgo.Client, topic, key string, value []byte) *kgo.Record {
	t.Helper()
	r := &kgo.Record{Topic: topic, Key: []byte(key), Value: value}
	if err := cl.ProduceSync(t.Context(), r).FirstErr(); err != nil {
		t.Fatal(err)
	}
	return r
}

// await reads topic from the start until match finds a record.
func await(t *testing.T, broker, topic string, match func(*kgo.Record) bool) *kgo.Record {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	for {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("no matching record on %s", topic)
		}
		for _, r := range fetches.Records() {
			if match(r) {
				return r
			}
		}
	}
}

// awaitCommitted waits until the group's committed offset is past r.
func awaitCommitted(t *testing.T, broker string, r *kgo.Record) {
	t.Helper()
	adm := kadm.NewClient(client(t, broker))
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		offsets, err := adm.FetchOffsets(t.Context(), group)
		if err == nil {
			if o, ok := offsets.Lookup(r.Topic, r.Partition); ok && o.At > r.Offset {
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("group never committed past %s/%d@%d", r.Topic, r.Partition, r.Offset)
}

func TestReadyOnlyAfterJoiningTheGroup(t *testing.T) {
	broker := newCluster(t)
	c, err := New(Config{Brokers: []string{broker}, Group: group, Concurrency: 1, TaskTimeout: time.Second},
		contractSet(t), generate.New(fake.New(fake.Config{}), contractSet(t)), quiet)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.Ready(); err == nil || !strings.Contains(err.Error(), "has not joined") {
		t.Fatalf("ready before polling: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	awaitReady(t, c)
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestCourseRequestedProducesAValidCourseOutlinedAndCommits(t *testing.T) {
	broker := newCluster(t)
	set := contractSet(t)
	c := start(t, broker, generate.New(fake.New(fake.Config{Seed: 3}), set), 4)
	awaitReady(t, c)

	value, jobID, courseID := requested(t)
	sent := produce(t, client(t, broker), courseID, value)

	out := await(t, broker, events.TopicCourseOutlined, func(r *kgo.Record) bool { return string(r.Key) == courseID })
	if err := set.Validate(contracts.CourseOutlined, out.Value); err != nil {
		t.Fatalf("course.outlined violates its contract: %v", err)
	}
	var ev struct {
		events.Envelope
		Payload struct {
			Status  string          `json:"status"`
			Outline json.RawMessage `json:"outline"`
			Usage   generate.Usage  `json:"usage"`
		} `json:"payload"`
	}
	if err := json.Unmarshal(out.Value, &ev); err != nil {
		t.Fatal(err)
	}
	if ev.Type != events.TopicCourseOutlined || ev.JobID != jobID || ev.CourseID != courseID || ev.SchemaVersion != 1 || ev.Attempt != 1 {
		t.Fatalf("envelope %+v", ev.Envelope)
	}
	if ev.Payload.Status != "OK" || len(ev.Payload.Usage.Calls) != 1 || ev.Payload.Usage.Calls[0].Purpose != llm.PurposeOutline {
		t.Fatalf("payload status=%s usage=%+v", ev.Payload.Status, ev.Payload.Usage)
	}
	if err := set.Validate(contracts.CourseOutline, ev.Payload.Outline); err != nil {
		t.Fatalf("outline: %v", err)
	}
	awaitCommitted(t, broker, sent)
}

func TestAProviderFailureIsRetriedThenPublishedAsFailedAndDeadLettered(t *testing.T) {
	broker := newCluster(t)
	set := contractSet(t)
	c := start(t, broker, generate.New(fake.New(fake.Config{FailureRate: 1}), set, fastRetry), 1)
	awaitReady(t, c)

	value, _, courseID := requested(t)
	sent := produce(t, client(t, broker), courseID, value)

	out := await(t, broker, events.TopicCourseOutlined, func(r *kgo.Record) bool { return string(r.Key) == courseID })
	if err := set.Validate(contracts.CourseOutlined, out.Value); err != nil {
		t.Fatalf("contract: %v", err)
	}
	var ev struct {
		Payload struct {
			Status string         `json:"status"`
			Error  events.Error   `json:"error"`
			Usage  generate.Usage `json:"usage"`
		} `json:"payload"`
	}
	_ = json.Unmarshal(out.Value, &ev)
	if ev.Payload.Status != "FAILED" || ev.Payload.Error.Class != generate.ClassProviderError || len(ev.Payload.Usage.Calls) != 3 {
		t.Fatalf("payload %+v", ev.Payload)
	}
	dead := await(t, broker, events.DLQ(events.TopicCourseRequested), func(r *kgo.Record) bool { return string(r.Key) == courseID })
	assertDLQCopy(t, dead, sent, generate.ClassProviderError, 3)
	awaitCommitted(t, broker, sent)
}

func TestAnUnknownSchemaVersionGoesToTheDlqWithoutRetryAndIsCommitted(t *testing.T) {
	broker := newCluster(t)
	gen := &countingGen{}
	c := start(t, broker, gen, 2)
	awaitReady(t, c)

	value, _, courseID := requested(t)
	var m map[string]any
	_ = json.Unmarshal(value, &m)
	m["schemaVersion"] = 99
	value, _ = json.Marshal(m)
	sent := produce(t, client(t, broker), courseID, value)

	dead := await(t, broker, events.DLQ(events.TopicCourseRequested), func(r *kgo.Record) bool { return string(r.Key) == courseID })
	if string(dead.Value) != string(value) {
		t.Fatal("DLQ record is not the original value")
	}
	for k, want := range map[string]string{
		"error_class": ClassUnknownSchemaVersion, "attempts": "1", "worker_version": "test", "provider": "fake",
		"source_topic": events.TopicCourseRequested,
	} {
		if got := header(dead, k); got != want {
			t.Errorf("header %s = %q, want %q", k, got, want)
		}
	}
	if !strings.Contains(header(dead, "error_message"), "99") || header(dead, "first_failed_at") == "" {
		t.Errorf("headers %v", dead.Headers)
	}
	awaitCommitted(t, broker, sent)
	if n := gen.calls.Load(); n != 0 {
		t.Fatalf("generator called %d times for an unknown version", n)
	}
}

func TestInvalidRecordsGoToTheDlq(t *testing.T) {
	broker := newCluster(t)
	gen := &countingGen{}
	c := start(t, broker, gen, 2)
	awaitReady(t, c)
	cl := client(t, broker)

	notJSON := produce(t, cl, "k-not-json", []byte("not json"))
	value, _, _ := requested(t)
	var m map[string]any
	_ = json.Unmarshal(value, &m)
	delete(m["payload"].(map[string]any), "topic")
	noTopic, _ := json.Marshal(m)
	invalid := produce(t, cl, "k-no-topic", noTopic)

	for _, key := range []string{"k-not-json", "k-no-topic"} {
		dead := await(t, broker, events.DLQ(events.TopicCourseRequested), func(r *kgo.Record) bool { return string(r.Key) == key })
		if got := header(dead, "error_class"); got != ClassInvalidEvent {
			t.Errorf("%s: error_class %q", key, got)
		}
	}
	awaitCommitted(t, broker, notJSON)
	awaitCommitted(t, broker, invalid)
	if n := gen.calls.Load(); n != 0 {
		t.Fatalf("generator called %d times for invalid records", n)
	}
}

func TestLessonRequestedProducesAValidLessonCompletedKeyedByCourseAndCommits(t *testing.T) {
	broker := newCluster(t)
	set := contractSet(t)
	c := start(t, broker, generate.New(fake.New(fake.Config{Seed: 3}), set), 4)
	awaitReady(t, c)

	value, jobID, courseID, lessonID := lessonRequested(t)
	sent := produceTo(t, client(t, broker), events.TopicLessonRequested, lessonID, value)

	out := await(t, broker, events.TopicLessonCompleted, func(r *kgo.Record) bool { return string(r.Key) == courseID })
	if err := set.Validate(contracts.LessonCompleted, out.Value); err != nil {
		t.Fatalf("lesson.completed violates its contract: %v", err)
	}
	var ev struct {
		events.Envelope
		Payload struct {
			LessonID             string          `json:"lessonId"`
			Revision             int             `json:"revision"`
			Status               string          `json:"status"`
			Content              json.RawMessage `json:"content"`
			ContentSchemaVersion int             `json:"contentSchemaVersion"`
			Usage                generate.Usage  `json:"usage"`
		} `json:"payload"`
	}
	if err := json.Unmarshal(out.Value, &ev); err != nil {
		t.Fatal(err)
	}
	if ev.Type != events.TopicLessonCompleted || ev.JobID != jobID || ev.CourseID != courseID || ev.Attempt != 1 {
		t.Fatalf("envelope %+v", ev.Envelope)
	}
	p := ev.Payload
	if p.LessonID != lessonID || p.Revision != 0 || p.Status != "SUCCEEDED" || p.ContentSchemaVersion != 1 ||
		len(p.Usage.Calls) != 1 || p.Usage.Calls[0].Purpose != llm.PurposeLesson {
		t.Fatalf("payload %+v", p)
	}
	var content struct {
		Title string `json:"title"`
	}
	_ = json.Unmarshal(p.Content, &content)
	if content.Title != "Consumer groups" { // the fixture's lessonTitle
		t.Fatalf("content title %q", content.Title)
	}
	awaitCommitted(t, broker, sent)
}

func TestALessonThatStaysInvalidAfterRepairAndRetriesIsFailedAndDeadLettered(t *testing.T) {
	broker := newCluster(t)
	set := contractSet(t)
	m := &dlqCount{}
	c := startWith(t, broker, generate.New(fake.New(fake.Config{InvalidJSONRate: 1}), set, fastRetry), 1, m)
	awaitReady(t, c)

	value, _, courseID, lessonID := lessonRequested(t)
	sent := produceTo(t, client(t, broker), events.TopicLessonRequested, lessonID, value)

	out := await(t, broker, events.TopicLessonCompleted, func(r *kgo.Record) bool { return string(r.Key) == courseID })
	if err := set.Validate(contracts.LessonCompleted, out.Value); err != nil {
		t.Fatalf("contract: %v", err)
	}
	var ev struct {
		Payload struct {
			LessonID string          `json:"lessonId"`
			Status   string          `json:"status"`
			Content  json.RawMessage `json:"content"`
			Error    events.Error    `json:"error"`
			Usage    generate.Usage  `json:"usage"`
		} `json:"payload"`
	}
	_ = json.Unmarshal(out.Value, &ev)
	p := ev.Payload
	if p.LessonID != lessonID || p.Status != "FAILED" || p.Content != nil || p.Error.Class != generate.ClassInvalidSyntax {
		t.Fatalf("payload %+v", p)
	}
	// Three attempts, each a lesson call and a repair call, all invalid.
	if len(p.Usage.Calls) != 6 {
		t.Fatalf("calls %+v", p.Usage.Calls)
	}
	for i, call := range p.Usage.Calls {
		want := llm.PurposeLesson
		if i%2 == 1 {
			want = llm.PurposeRepair
		}
		if call.Purpose != want || call.Outcome != llm.OutcomeInvalidSyntax {
			t.Fatalf("call %d: %+v", i, call)
		}
	}
	dead := await(t, broker, events.DLQ(events.TopicLessonRequested), func(r *kgo.Record) bool { return string(r.Key) == lessonID })
	assertDLQCopy(t, dead, sent, generate.ClassInvalidSyntax, 3)
	awaitCommitted(t, broker, sent)
	if n := m.get("lesson.requested.dlq/INVALID_SYNTAX"); n != 1 {
		t.Fatalf("DLQ metric %d", n)
	}
}

// A task that succeeds after a retry publishes its result and nothing on the DLQ.
func TestALessonThatSucceedsOnARetryIsNotDeadLettered(t *testing.T) {
	broker := newCluster(t)
	set := contractSet(t)
	m := &dlqCount{}
	// Seed 3, 50% failures: find a lesson whose first try fails and second succeeds.
	p := fake.New(fake.Config{Seed: 3, FailureRate: 0.5})
	c := startWith(t, broker, generate.New(p, set, fastRetry), 1, m)
	awaitReady(t, c)

	var value []byte
	var courseID, lessonID string
	for range 50 {
		value, _, courseID, lessonID = lessonRequested(t)
		req := llm.LessonRequest{LessonID: lessonID, PromptVersion: 1, Attempt: llm.Attempt{Delivery: 1, Try: 1}}
		if _, err := p.GenerateLesson(context.Background(), req); err == nil {
			continue
		}
		req.Attempt.Try = 2
		if _, err := p.GenerateLesson(context.Background(), req); err == nil {
			break
		}
	}
	sent := produceTo(t, client(t, broker), events.TopicLessonRequested, lessonID, value)
	out := await(t, broker, events.TopicLessonCompleted, func(r *kgo.Record) bool { return string(r.Key) == courseID })
	var ev struct {
		Payload struct {
			Status string         `json:"status"`
			Usage  generate.Usage `json:"usage"`
		} `json:"payload"`
	}
	_ = json.Unmarshal(out.Value, &ev)
	if ev.Payload.Status != "SUCCEEDED" || len(ev.Payload.Usage.Calls) != 2 || ev.Payload.Usage.Calls[0].Outcome != llm.OutcomeError {
		t.Fatalf("payload %+v", ev.Payload)
	}
	awaitCommitted(t, broker, sent)
	if len(m.n) != 0 {
		t.Fatalf("dead-lettered: %v", m.n)
	}
}

func TestAnInvalidLessonRequestedGoesToItsDlqWithoutAnLLMCall(t *testing.T) {
	broker := newCluster(t)
	gen := &countingGen{}
	c := start(t, broker, gen, 2)
	awaitReady(t, c)
	cl := client(t, broker)

	unknown, _, _ := fixture(t, events.TopicLessonRequested, func(m map[string]any) { m["schemaVersion"] = 2 })
	noTitle, _, _ := fixture(t, events.TopicLessonRequested, func(m map[string]any) {
		delete(m["payload"].(map[string]any), "lessonTitle")
	})
	sentUnknown := produceTo(t, cl, events.TopicLessonRequested, "k-unknown", unknown)
	sentInvalid := produceTo(t, cl, events.TopicLessonRequested, "k-no-title", noTitle)

	for key, class := range map[string]string{"k-unknown": ClassUnknownSchemaVersion, "k-no-title": ClassInvalidEvent} {
		dead := await(t, broker, events.DLQ(events.TopicLessonRequested), func(r *kgo.Record) bool { return string(r.Key) == key })
		if got := header(dead, "error_class"); got != class {
			t.Errorf("%s: error_class %q, want %q", key, got, class)
		}
		if got := header(dead, "source_topic"); got != events.TopicLessonRequested {
			t.Errorf("%s: source_topic %q", key, got)
		}
	}
	awaitCommitted(t, broker, sentUnknown)
	awaitCommitted(t, broker, sentInvalid)
	if n := gen.calls.Load(); n != 0 {
		t.Fatalf("generator called %d times for invalid records", n)
	}
}

func TestConcurrencyOneProcessesOneRecordAtATime(t *testing.T) {
	for _, tc := range []struct {
		concurrency int
		check       func(maxInFlight int32) bool
		want        string
	}{
		{1, func(n int32) bool { return n == 1 }, "exactly 1"},
		{3, func(n int32) bool { return n > 1 && n <= 3 }, "2 or 3"},
	} {
		t.Run("", func(t *testing.T) {
			broker := newCluster(t)
			// Queue records on every partition before the consumer starts.
			var last []*kgo.Record
			for i := 0; i < 9; i++ {
				value, _, courseID := requested(t)
				r := &kgo.Record{Topic: events.TopicCourseRequested, Key: []byte(courseID), Value: value, Partition: int32(i % 3)}
				last = append(last, r)
			}
			p, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.RecordPartitioner(kgo.ManualPartitioner()))
			if err != nil {
				t.Fatal(err)
			}
			if err := p.ProduceSync(t.Context(), last...).FirstErr(); err != nil {
				t.Fatal(err)
			}
			p.Close()

			gen := &countingGen{delay: 100 * time.Millisecond}
			start(t, broker, gen, tc.concurrency)
			for _, r := range last {
				awaitCommitted(t, broker, r)
			}
			if n := gen.maxInFlight.Load(); !tc.check(n) {
				t.Fatalf("concurrency %d: max in-flight outline calls %d, want %s", tc.concurrency, n, tc.want)
			}
		})
	}
}

// countingGen records calls and the most calls in flight at once, and
// returns the contract fixture outline (lessons are not expected).
type countingGen struct {
	delay       time.Duration
	calls       atomic.Int32
	inFlight    atomic.Int32
	maxInFlight atomic.Int32
	mu          sync.Mutex
}

func (g *countingGen) Outline(ctx context.Context, _ generate.Request) (json.RawMessage, generate.Usage, error) {
	g.calls.Add(1)
	n := g.inFlight.Add(1)
	defer g.inFlight.Add(-1)
	g.mu.Lock()
	if n > g.maxInFlight.Load() {
		g.maxInFlight.Store(n)
	}
	g.mu.Unlock()
	select {
	case <-time.After(g.delay):
	case <-ctx.Done():
		return nil, generate.Usage{}, errors.New("cancelled")
	}
	b, err := os.ReadFile("../../../contracts/examples/llm/course-outline.valid.json")
	if err != nil {
		return nil, generate.Usage{}, err
	}
	return b, generate.Usage{Calls: []llm.Call{{
		Purpose: llm.PurposeOutline, Provider: "fake", Model: "fake", Outcome: llm.OutcomeOK,
	}}}, nil
}

func (g *countingGen) Lesson(context.Context, llm.LessonRequest) (json.RawMessage, generate.Usage, error) {
	g.calls.Add(1)
	return nil, generate.Usage{}, errors.New("countingGen does not generate lessons")
}
