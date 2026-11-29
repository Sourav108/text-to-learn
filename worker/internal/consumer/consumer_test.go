package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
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
		kfake.SeedTopics(1, events.DLQ(events.TopicCourseRequested)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c.ListenAddrs()[0]
}

// start creates a consumer and runs it until the test ends.
func start(t *testing.T, broker string, gen OutlineGenerator, concurrency int) *Consumer {
	t.Helper()
	c, err := New(Config{
		Brokers: []string{broker}, Group: group, Concurrency: concurrency, TaskTimeout: 10 * time.Second,
		Provider: "fake", WorkerVersion: "test",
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

// requested returns the course.requested fixture with fresh ids.
func requested(t *testing.T) (value []byte, jobID, courseID string) {
	t.Helper()
	b, err := os.ReadFile("../../../contracts/examples/events/course.requested.valid.json")
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	jobID, courseID = events.NewUUIDv7(), events.NewUUIDv7()
	m["eventId"], m["jobId"], m["courseId"] = events.NewUUIDv7(), jobID, courseID
	value, err = json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return value, jobID, courseID
}

func produce(t *testing.T, cl *kgo.Client, key string, value []byte) *kgo.Record {
	t.Helper()
	r := &kgo.Record{Topic: events.TopicCourseRequested, Key: []byte(key), Value: value}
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

func header(r *kgo.Record, key string) string {
	for _, h := range r.Headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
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
		contractSet(t), generate.New(fake.New(fake.Config{}), contractSet(t), 1), quiet)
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
	c := start(t, broker, generate.New(fake.New(fake.Config{Seed: 3}), set, 1), 4)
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

func TestAProviderFailurePublishesFailedWithUsage(t *testing.T) {
	broker := newCluster(t)
	set := contractSet(t)
	c := start(t, broker, generate.New(fake.New(fake.Config{FailureRate: 1}), set, 1), 1)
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
	if ev.Payload.Status != "FAILED" || ev.Payload.Error.Class == "" || len(ev.Payload.Usage.Calls) != 1 {
		t.Fatalf("payload %+v", ev.Payload)
	}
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
// returns the contract fixture outline.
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
