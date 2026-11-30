// Package consumer runs the worker's Kafka consumer group: it consumes task
// topics, does the work, publishes the result event, and only then commits
// the record's offset. A crash at any point means redelivery, never loss.
//
// It handles course.requested -> course.outlined and lesson.requested ->
// lesson.completed. Retries and repair happen inside the generator (see
// package generate). A task that still fails is not an error here: it is
// published as a FAILED result (with the usage so far), so the API can finish
// the job, and the task record is copied to <topic>.dlq with the failure
// class, the attempts made and when the first one failed, for replay.
//
// Records are processed in order within a partition, and up to Concurrency
// partitions at once. With a real provider Concurrency is 1 (see config):
// one record at a time, so a course stays under the free-tier RPM until the
// Milestone 3 rate limiter.
//
// Poison records never block a partition: a record that is not a supported
// event goes to <topic>.dlq with no retry (unknown schemaVersion included,
// logged at error level), and its offset is committed.
package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"golang.org/x/sync/errgroup"

	"github.com/Sourav108/text-to-learn/worker/internal/contracts"
	"github.com/Sourav108/text-to-learn/worker/internal/events"
	"github.com/Sourav108/text-to-learn/worker/internal/generate"
	"github.com/Sourav108/text-to-learn/worker/internal/llm"
)

// DLQ error classes (header error_class).
const (
	ClassUnknownSchemaVersion = "UNKNOWN_SCHEMA_VERSION"
	ClassInvalidEvent         = "INVALID_EVENT"
)

// maxErrorMessage is the contract's limit on error.message.
const maxErrorMessage = 2000

// Generator produces validated outlines and lessons (generate.Service in
// production). Errors are *generate.Failure where the class is known.
type Generator interface {
	Outline(ctx context.Context, req generate.Request) (json.RawMessage, generate.Usage, error)
	Lesson(ctx context.Context, req llm.LessonRequest) (json.RawMessage, generate.Usage, error)
}

// DLQMetrics counts records published to dead-letter topics.
type DLQMetrics interface {
	DeadLettered(topic, class string)
}

// Config configures a Consumer.
type Config struct {
	Brokers []string
	Group   string
	// Concurrency is how many partitions are processed at once.
	Concurrency int
	// TaskTimeout bounds one record's work (the LLM calls).
	TaskTimeout time.Duration
	// Provider and WorkerVersion are reported in DLQ headers.
	Provider      string
	WorkerVersion string
	// Metrics counts dead-lettered records (optional).
	Metrics DLQMetrics
	// ExtraOpts are added to the client options (tests).
	ExtraOpts []kgo.Opt
}

// Consumer is the worker's consumer group member.
type Consumer struct {
	cfg       Config
	client    *kgo.Client
	contracts *contracts.Set
	gen       Generator
	log       *slog.Logger
	assigned  atomic.Bool
	commitMu  sync.Mutex
}

// Topics the worker consumes.
var consumed = []string{events.TopicCourseRequested, events.TopicLessonRequested}

// New creates the client and starts joining the group in the background.
func New(cfg Config, set *contracts.Set, gen Generator, log *slog.Logger) (*Consumer, error) {
	if cfg.Concurrency < 1 {
		return nil, errors.New("consumer: concurrency must be >= 1")
	}
	c := &Consumer{cfg: cfg, contracts: set, gen: gen, log: log}
	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(consumed...),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		// Offsets are committed by hand, after the result is published.
		kgo.DisableAutoCommit(),
		// No rebalance while a batch is in flight, so a commit can never
		// land on a partition this member no longer owns.
		kgo.BlockRebalanceOnPoll(),
		kgo.SessionTimeout(15 * time.Second),
		kgo.RebalanceTimeout(cfg.TaskTimeout + 30*time.Second),
		kgo.OnPartitionsAssigned(func(context.Context, *kgo.Client, map[string][]int32) {
			// Called on every completed join, even with nothing assigned.
			c.assigned.Store(true)
		}),
		kgo.OnPartitionsLost(func(context.Context, *kgo.Client, map[string][]int32) {
			c.assigned.Store(false)
		}),
		// Idempotent producer (franz-go's default), acks from all ISRs.
		kgo.RequiredAcks(kgo.AllISRAcks()),
	}
	opts = append(opts, cfg.ExtraOpts...)
	client, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("kafka client: %w", err)
	}
	c.client = client
	return c, nil
}

// Ready returns nil once the consumer has joined its group.
func (c *Consumer) Ready() error {
	if !c.assigned.Load() {
		return errors.New("kafka consumer has not joined group " + c.cfg.Group)
	}
	return nil
}

// Close leaves the group and closes the client.
func (c *Consumer) Close() { c.client.Close() }

// Run polls and processes until ctx is cancelled. Work already started when
// ctx is cancelled is finished and committed first (bounded by TaskTimeout).
// It returns an error only if a result could not be published: the record
// stays uncommitted and is redelivered to whichever member owns it next.
func (c *Consumer) Run(ctx context.Context) error {
	maxPoll := 100
	if c.cfg.Concurrency == 1 {
		maxPoll = 1
	}
	for {
		fetches := c.client.PollRecords(ctx, maxPoll)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			c.client.AllowRebalance()
			return nil
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			c.log.Warn("kafka fetch error", "topic", topic, "partition", partition, "err", err)
		})
		err := c.process(ctx, fetches.Records())
		c.client.AllowRebalance()
		if err != nil {
			return err
		}
	}
}

// process handles a batch: partitions in parallel (up to Concurrency),
// records within a partition in order, each committed once its output is
// published.
func (c *Consumer) process(ctx context.Context, records []*kgo.Record) error {
	if len(records) == 0 {
		return nil
	}
	type tp struct {
		topic     string
		partition int32
	}
	var order []tp
	byPartition := map[tp][]*kgo.Record{}
	for _, r := range records {
		k := tp{r.Topic, r.Partition}
		if _, ok := byPartition[k]; !ok {
			order = append(order, k)
		}
		byPartition[k] = append(byPartition[k], r)
	}

	g, gctx := errgroup.WithContext(context.WithoutCancel(ctx))
	g.SetLimit(c.cfg.Concurrency)
	for _, k := range order {
		recs := byPartition[k]
		g.Go(func() error {
			for _, r := range recs {
				if gctx.Err() != nil || ctx.Err() != nil {
					return nil // stop after the current record; the rest are redelivered
				}
				if err := c.handleAndCommit(gctx, r); err != nil {
					return err
				}
			}
			return nil
		})
	}
	return g.Wait()
}

func (c *Consumer) handleAndCommit(ctx context.Context, r *kgo.Record) error {
	out := c.handle(ctx, r)
	if err := c.client.ProduceSync(ctx, out...).FirstErr(); err != nil {
		return fmt.Errorf("publishing result of %s/%d@%d: %w", r.Topic, r.Partition, r.Offset, err)
	}
	if c.cfg.Metrics != nil {
		for _, o := range out {
			if strings.HasSuffix(o.Topic, events.DLQ("")) {
				c.cfg.Metrics.DeadLettered(o.Topic, header(o, "error_class"))
			}
		}
	}
	c.commitMu.Lock()
	err := c.client.CommitRecords(ctx, r)
	c.commitMu.Unlock()
	if err != nil {
		// The result is published; redelivery would repeat the work, and the
		// API ignores the duplicate result.
		c.log.Warn("offset commit failed", "topic", r.Topic, "partition", r.Partition, "offset", r.Offset, "err", err)
	}
	return nil
}

// handle turns one consumed record into the records to publish: the result
// event, or the record itself on the DLQ.
func (c *Consumer) handle(ctx context.Context, r *kgo.Record) []*kgo.Record {
	env, err := events.Peek(r.Value)
	if errors.Is(err, events.ErrNoVersion) {
		return []*kgo.Record{c.dlq(r, ClassInvalidEvent, err.Error())}
	}
	if !events.Supported(env.SchemaVersion) {
		c.log.Error("unknown event schemaVersion", "topic", r.Topic, "partition", r.Partition,
			"offset", r.Offset, "eventId", env.EventID, "type", env.Type,
			"schemaVersion", env.SchemaVersion, "supported", events.SupportedVersions())
		return []*kgo.Record{c.dlq(r, ClassUnknownSchemaVersion,
			fmt.Sprintf("schemaVersion %d is not supported (supported: %v)", env.SchemaVersion, events.SupportedVersions()))}
	}
	if err != nil {
		return []*kgo.Record{c.dlq(r, ClassInvalidEvent, err.Error())}
	}
	if env.Type != r.Topic {
		return []*kgo.Record{c.dlq(r, ClassInvalidEvent, fmt.Sprintf("type %q on topic %s", env.Type, r.Topic))}
	}
	if err := c.contracts.Validate(contracts.ForEvent(env.Type), r.Value); err != nil {
		return []*kgo.Record{c.dlq(r, ClassInvalidEvent, err.Error())}
	}

	switch r.Topic {
	case events.TopicCourseRequested:
		return c.courseRequested(ctx, r, env)
	case events.TopicLessonRequested:
		return c.lessonRequested(ctx, r, env)
	default:
		return []*kgo.Record{c.dlq(r, ClassInvalidEvent, "worker does not handle topic "+r.Topic)}
	}
}

// courseRequested generates the outline and returns the course.outlined
// record (OK, or FAILED with the error and the usage so far, plus the task on
// the DLQ).
func (c *Consumer) courseRequested(ctx context.Context, r *kgo.Record, env events.Envelope) []*kgo.Record {
	var p events.CourseRequested
	_ = json.Unmarshal(env.Payload, &p) // the contract check passed
	req := generate.Request{
		Topic: p.Topic, TopicNorm: p.TopicNorm, PromptVersion: p.PromptVersion,
		Constraints: llm.Constraints{
			Modules:          llm.Range(p.Constraints.Modules),
			LessonsPerModule: llm.Range(p.Constraints.LessonsPerModule),
		},
		Delivery: env.Attempt,
	}

	tctx, cancel := context.WithTimeout(ctx, c.cfg.TaskTimeout)
	defer cancel()
	start := time.Now()
	outline, usage, err := c.gen.Outline(tctx, req)
	if usage.Calls == nil {
		usage.Calls = []llm.Call{}
	}
	payload := events.CourseOutlined{Status: "OK", Outline: outline, Usage: usage}
	var dead *kgo.Record
	if err != nil {
		e, f := failure(err)
		payload = events.CourseOutlined{Status: "FAILED", Usage: usage, Error: e}
		dead = c.dlqFailure(r, f)
		c.log.Warn("outline failed", "jobId", env.JobID, "courseId", env.CourseID, "topicNorm", p.TopicNorm,
			"class", e.Class, "error", e.Message, "attempts", f.Attempts, "calls", len(usage.Calls), "elapsed", time.Since(start))
	} else {
		c.log.Info("outline generated", "jobId", env.JobID, "courseId", env.CourseID, "topicNorm", p.TopicNorm,
			"calls", len(usage.Calls), "elapsed", time.Since(start))
	}

	value, err := c.event(events.TopicCourseOutlined, env, payload)
	if err != nil {
		c.log.Error("course.outlined failed its own contract", "jobId", env.JobID, "err", err)
		value, err = c.event(events.TopicCourseOutlined, env, events.CourseOutlined{
			Status: "FAILED", Usage: usage,
			Error: &events.Error{Class: generate.ClassInternal, Message: truncate(err.Error(), maxErrorMessage)},
		})
		if err != nil {
			// Unreachable unless the contract changed under us; dead-letter the task.
			return []*kgo.Record{c.dlq(r, ClassInvalidEvent, "cannot build a valid course.outlined: "+err.Error())}
		}
	}
	return withDLQ(&kgo.Record{
		Topic: events.TopicCourseOutlined, Key: []byte(env.CourseID), Value: value,
		Headers: passThrough(r, "traceparent"),
	}, dead)
}

// lessonRequested generates one lesson and returns the lesson.completed
// record (SUCCEEDED with the content, or FAILED with the error and the usage
// so far, plus the task on the DLQ), keyed by course id so one course's
// results stay in order.
func (c *Consumer) lessonRequested(ctx context.Context, r *kgo.Record, env events.Envelope) []*kgo.Record {
	var p events.LessonRequested
	_ = json.Unmarshal(env.Payload, &p) // the contract check passed
	req := llm.LessonRequest{
		LessonID: p.LessonID, Revision: p.Revision, PromptVersion: p.PromptVersion,
		CourseTitle: p.CourseTitle, ModuleTitle: p.ModuleTitle, ModuleObjectives: p.ModuleObjectives,
		LessonTitle: p.LessonTitle, SiblingLessonTitles: p.SiblingLessonTitles,
		Attempt: llm.Attempt{Delivery: env.Attempt},
	}

	tctx, cancel := context.WithTimeout(ctx, c.cfg.TaskTimeout)
	defer cancel()
	start := time.Now()
	content, usage, err := c.gen.Lesson(tctx, req)
	if usage.Calls == nil {
		usage.Calls = []llm.Call{}
	}
	payload := events.LessonCompleted{
		LessonID: p.LessonID, Revision: p.Revision, Status: "SUCCEEDED", Content: content,
		ContentSchemaVersion: events.ContentSchemaVersion, Usage: usage,
	}
	var dead *kgo.Record
	if err != nil {
		e, f := failure(err)
		payload.Status, payload.Content, payload.Error = "FAILED", nil, e
		dead = c.dlqFailure(r, f)
		c.log.Warn("lesson failed", "jobId", env.JobID, "courseId", env.CourseID, "lessonId", p.LessonID,
			"class", e.Class, "error", e.Message, "attempts", f.Attempts, "calls", len(usage.Calls), "elapsed", time.Since(start))
	} else {
		c.log.Info("lesson generated", "jobId", env.JobID, "courseId", env.CourseID, "lessonId", p.LessonID,
			"calls", len(usage.Calls), "elapsed", time.Since(start))
	}

	value, err := c.event(events.TopicLessonCompleted, env, payload)
	if err != nil {
		c.log.Error("lesson.completed failed its own contract", "jobId", env.JobID, "lessonId", p.LessonID, "err", err)
		payload.Status, payload.Content = "FAILED", nil
		payload.Error = &events.Error{Class: generate.ClassInternal, Message: truncate(err.Error(), maxErrorMessage)}
		value, err = c.event(events.TopicLessonCompleted, env, payload)
		if err != nil {
			// Unreachable unless the contract changed under us; dead-letter the task.
			return []*kgo.Record{c.dlq(r, ClassInvalidEvent, "cannot build a valid lesson.completed: "+err.Error())}
		}
	}
	return withDLQ(&kgo.Record{
		Topic: events.TopicLessonCompleted, Key: []byte(env.CourseID), Value: value,
		Headers: passThrough(r, "traceparent"),
	}, dead)
}

// withDLQ is the records to publish for a task: its result, then its DLQ
// copy if it failed.
func withDLQ(result, dead *kgo.Record) []*kgo.Record {
	if dead == nil {
		return []*kgo.Record{result}
	}
	return []*kgo.Record{result, dead}
}

// failure turns a generation error into an event error object, and returns
// the *generate.Failure it came from.
func failure(err error) (*events.Error, *generate.Failure) {
	var f *generate.Failure
	if !errors.As(err, &f) {
		f = &generate.Failure{Class: generate.ClassInternal, Msg: err.Error(), Attempts: 1}
	}
	return &events.Error{Class: f.Class, Message: truncate(f.Msg, maxErrorMessage)}, f
}

// event builds an envelope and checks it against the event's contract.
func (c *Consumer) event(eventType string, task events.Envelope, payload any) ([]byte, error) {
	value, err := events.New(eventType, task.JobID, task.CourseID, task.Attempt, payload)
	if err != nil {
		return nil, err
	}
	if err := c.contracts.Validate(contracts.ForEvent(eventType), value); err != nil {
		return nil, err
	}
	return value, nil
}

// dlq copies a record that could not be processed at all (it was never
// attempted) to its topic's DLQ.
func (c *Consumer) dlq(r *kgo.Record, class, message string) *kgo.Record {
	return c.deadLetter(r, class, message, 1, time.Now())
}

// dlqFailure copies a task whose generation failed to its topic's DLQ.
func (c *Consumer) dlqFailure(r *kgo.Record, f *generate.Failure) *kgo.Record {
	first := f.FirstFailedAt
	if first.IsZero() {
		first = time.Now()
	}
	return c.deadLetter(r, f.Class, f.Msg, max(f.Attempts, 1), first)
}

// deadLetter copies a record to its topic's DLQ with the PLAN.md headers,
// plus where it came from (for replay).
func (c *Consumer) deadLetter(r *kgo.Record, class, message string, attempts int, firstFailed time.Time) *kgo.Record {
	c.log.Warn("dead-lettering record", "topic", r.Topic, "partition", r.Partition, "offset", r.Offset,
		"class", class, "error", message, "attempts", attempts)
	h := []kgo.RecordHeader{
		{Key: "error_class", Value: []byte(class)},
		{Key: "error_message", Value: []byte(truncate(message, maxErrorMessage))},
		{Key: "attempts", Value: []byte(strconv.Itoa(attempts))},
		{Key: "first_failed_at", Value: []byte(firstFailed.UTC().Format(time.RFC3339Nano))},
		{Key: "worker_version", Value: []byte(c.cfg.WorkerVersion)},
		{Key: "provider", Value: []byte(c.cfg.Provider)},
		{Key: "source_topic", Value: []byte(r.Topic)},
		{Key: "source_partition", Value: []byte(strconv.Itoa(int(r.Partition)))},
		{Key: "source_offset", Value: []byte(strconv.FormatInt(r.Offset, 10))},
	}
	h = append(h, passThrough(r, "traceparent")...)
	return &kgo.Record{Topic: events.DLQ(r.Topic), Key: r.Key, Value: r.Value, Headers: h}
}

func header(r *kgo.Record, key string) string {
	for _, h := range r.Headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

func passThrough(r *kgo.Record, keys ...string) []kgo.RecordHeader {
	var out []kgo.RecordHeader
	for _, h := range r.Headers {
		for _, k := range keys {
			if h.Key == k {
				out = append(out, h)
			}
		}
	}
	return out
}

// truncate cuts s to at most n bytes without splitting a UTF-8 sequence.
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return strings.ToValidUTF8(s[:n], "")
}
