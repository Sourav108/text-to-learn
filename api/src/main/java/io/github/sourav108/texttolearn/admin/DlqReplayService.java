package io.github.sourav108.texttolearn.admin;

import io.github.sourav108.texttolearn.common.ApiException;
import io.github.sourav108.texttolearn.event.Topics;
import io.github.sourav108.texttolearn.job.JobRepository;
import io.github.sourav108.texttolearn.job.JobView;
import io.github.sourav108.texttolearn.lesson.LessonRepository;
import io.github.sourav108.texttolearn.lesson.SweeperProperties;
import io.github.sourav108.texttolearn.outbox.OutboxRepository;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * Re-publishes dead-lettered records to their source topic ({@code POST /admin/dlq/replay}).
 *
 * <p>Each record is handled in its own transaction: any state change it needs, the outbox row that
 * re-publishes it, and a {@code dlq_replays} row that stops it being replayed twice. Publishing
 * goes through the outbox like every other event, so a replay is never half-done. A dry run makes
 * the same checks and changes nothing.
 *
 * <p>What can be replayed depends on the source topic, because the API owns state and a replayed
 * record must still fit it:
 *
 * <ul>
 *   <li>{@code course.outlined}, {@code lesson.completed} (dead-lettered by the API, e.g. an
 *       unknown {@code schemaVersion} before a deploy, or a database outage): re-published as they
 *       are. The API applies results with conditional updates, so a result that no longer fits is
 *       ignored as stale.
 *   <li>{@code course.requested}: only while the job is still QUEUED or OUTLINING (the envelope's
 *       {@code attempt} goes up by one). Once the worker has reported the outline FAILED, the job
 *       and course are FAILED, and the next {@code POST /courses} for the topic retries the course.
 *   <li>{@code lesson.requested}: only while the lesson is still QUEUED at the record's revision
 *       (for example the worker dead-lettered the task without a result). It counts as one more
 *       delivery ({@code attempts + 1}, which also restarts the sweeper's clock). A lesson the
 *       worker reported FAILED is not reopened: that is what regenerate is for, and reopening would
 *       send open SSE streams a lesson going backwards, which they drop.
 * </ul>
 *
 * Records that are not event envelopes cannot be replayed and are reported as skipped.
 *
 * <p><b>Attempt bound</b> ({@code ttl.sweeper.max-attempts}, default 3), so a poisoned record
 * cannot go DLQ → source → DLQ forever however often the endpoint is called. A replayed record that
 * fails again is dead-lettered at a new offset, so the once-per-record rule alone does not stop
 * that; the envelope's {@code eventId} survives every hop, so replays are counted per event. An
 * event has had {@code 1 + replays} deliveries; it is replayed only while that is below the bound.
 * On top, a {@code course.requested} is not replayed once its envelope {@code attempt} reaches the
 * bound, and a {@code lesson.requested} not once {@code lessons.attempts} does (that count also
 * includes the sweeper's re-enqueues; the sweeper then fails the lesson). Such records are reported
 * as {@link Action#EXHAUSTED}.
 */
@Service
public class DlqReplayService {

  private static final Logger log = LoggerFactory.getLogger(DlqReplayService.class);

  /** Topics with a DLQ, in pipeline order. */
  public static final List<String> SOURCE_TOPICS =
      List.of(
          Topics.COURSE_REQUESTED,
          Topics.COURSE_OUTLINED,
          Topics.LESSON_REQUESTED,
          Topics.LESSON_COMPLETED);

  private static final Set<String> RUNNING_JOB = Set.of("QUEUED", "OUTLINING");

  /** What happened to one record. */
  public enum Action {
    WOULD_REPLAY,
    REPLAYED,
    SKIPPED,
    ALREADY_REPLAYED,
    /** The event has used its attempts: it will never be replayed. */
    EXHAUSTED
  }

  /** Why a record is not replayed. */
  private record Refusal(Action action, String reason) {
    static Refusal skip(String reason) {
      return new Refusal(Action.SKIPPED, reason);
    }

    static Refusal exhausted(String reason) {
      return new Refusal(Action.EXHAUSTED, reason);
    }
  }

  /** One DLQ record and what was done with it. */
  public record Item(
      String dlqTopic,
      int partition,
      long offset,
      String sourceTopic,
      UUID jobId,
      String errorClass,
      String errorMessage,
      String attempts,
      String firstFailedAt,
      Action action,
      String reason) {}

  /** The result of one call. */
  public record Report(boolean dryRun, int scanned, boolean truncated, List<Item> records) {
    public Report {
      records = List.copyOf(records);
    }
  }

  private final DlqReader reader;
  private final DlqReplayRepository replays;
  private final JobRepository jobs;
  private final LessonRepository lessons;
  private final OutboxRepository outbox;
  private final JsonMapper json;
  private final TransactionTemplate tx;
  private final int maxRecords;
  private final int maxAttempts;

  public DlqReplayService(
      DlqReader reader,
      DlqReplayRepository replays,
      JobRepository jobs,
      LessonRepository lessons,
      OutboxRepository outbox,
      JsonMapper json,
      TransactionTemplate tx,
      SweeperProperties sweeper,
      @Value("${ttl.dlq.replay.max-records}") int maxRecords) {
    this.reader = reader;
    this.replays = replays;
    this.jobs = jobs;
    this.lessons = lessons;
    this.outbox = outbox;
    this.json = json;
    this.tx = tx;
    this.maxRecords = maxRecords;
    this.maxAttempts = sweeper.maxAttempts();
  }

  /**
   * Replays (or, with {@code dryRun}, reports) the DLQ records of {@code jobId} (all jobs if null)
   * on {@code topic} (a source or DLQ topic name; all four DLQs if null).
   */
  public Report replay(UUID jobId, String topic, boolean dryRun, String replayedBy) {
    List<String> dlqs = dlqTopics(topic);
    DlqReader.Scan scan =
        reader.read(
            dlqs, r -> jobId == null || jobId.equals(envelopeJobId(r).orElse(null)), maxRecords);
    List<Item> items = new ArrayList<>();
    for (DlqRecord r : scan.records()) {
      items.add(tx.execute(status -> handle(r, dryRun, replayedBy, status)));
    }
    long replayed = items.stream().filter(i -> i.action() == Action.REPLAYED).count();
    log.info(
        "DLQ replay by {} (jobId={}, topic={}, dryRun={}): scanned {}, matched {}, replayed {}",
        replayedBy,
        jobId,
        topic,
        dryRun,
        scan.scanned(),
        items.size(),
        replayed);
    return new Report(dryRun, scan.scanned(), scan.truncated(), items);
  }

  private static List<String> dlqTopics(String topic) {
    if (topic == null || topic.isBlank()) {
      return SOURCE_TOPICS.stream().map(Topics::dlq).toList();
    }
    String source =
        topic.endsWith(Topics.DLQ_SUFFIX)
            ? topic.substring(0, topic.length() - Topics.DLQ_SUFFIX.length())
            : topic;
    if (!SOURCE_TOPICS.contains(source)) {
      throw ApiException.badRequest(
          "topic must be one of " + SOURCE_TOPICS + " or its .dlq topic, got '" + topic + "'");
    }
    return List.of(Topics.dlq(source));
  }

  private Item handle(DlqRecord r, boolean dryRun, String replayedBy, TransactionStatus status) {
    Optional<ObjectNode> parsed = envelope(r);
    if (parsed.isEmpty()) {
      return item(
          r,
          null,
          Action.SKIPPED,
          "not an event envelope with a jobId and eventId: cannot be replayed");
    }
    ObjectNode event = parsed.get();
    UUID jobId = UUID.fromString(event.get("jobId").asString());
    UUID eventId = UUID.fromString(event.get("eventId").asString());
    if (replays.replayed(r)) {
      return item(r, jobId, Action.ALREADY_REPLAYED, "replayed before");
    }

    replays.lockEvent(eventId);
    int deliveries = 1 + replays.replaysOf(eventId);
    Refusal refusal =
        deliveries >= maxAttempts
            ? Refusal.exhausted(
                "attempts exhausted: event "
                    + eventId
                    + " has had "
                    + deliveries
                    + " deliveries (max "
                    + maxAttempts
                    + ")")
            : switch (r.sourceTopic()) {
              case Topics.COURSE_REQUESTED -> courseRequested(event, jobId);
              case Topics.LESSON_REQUESTED -> lessonRequested(event, dryRun);
              default -> null; // results: the API's conditional updates ignore stale ones
            };
    if (refusal != null) {
      status.setRollbackOnly();
      return item(r, jobId, refusal.action(), refusal.reason());
    }
    if (dryRun) {
      status.setRollbackOnly();
      return item(r, jobId, Action.WOULD_REPLAY, null);
    }

    Map<String, String> headers = new LinkedHashMap<>();
    if (r.header("traceparent") != null) {
      headers.put("traceparent", r.header("traceparent"));
    }
    headers.put("replayed_from", r.position());
    long outboxId = outbox.enqueue(r.sourceTopic(), r.key(), event, headers);
    if (!replays.record(r, eventId, jobId, replayedBy, outboxId)) {
      status.setRollbackOnly(); // a concurrent call replayed it first
      return item(r, jobId, Action.ALREADY_REPLAYED, "replayed concurrently");
    }
    log.info("DLQ record {} replayed to {} (outbox {})", r.position(), r.sourceTopic(), outboxId);
    return item(r, jobId, Action.REPLAYED, null);
  }

  /** Null if it can be replayed (and then bumps the envelope's attempt), else why not. */
  private Refusal courseRequested(ObjectNode event, UUID jobId) {
    Optional<JobView> job = jobs.find(jobId);
    if (job.isEmpty()) {
      return Refusal.skip("job not found");
    }
    if (!RUNNING_JOB.contains(job.get().status())) {
      return Refusal.skip(
          "job is "
              + job.get().status()
              + ": the outline step is over (a FAILED course is retried by the next POST /courses"
              + " for its topic)");
    }
    int attempt = event.path("attempt").asInt(1);
    if (attempt >= maxAttempts) {
      return Refusal.exhausted(
          "attempts exhausted: the outline task is at attempt "
              + attempt
              + " (max "
              + maxAttempts
              + "); the stuck-job guard fails the job");
    }
    event.put("attempt", attempt + 1);
    return null;
  }

  /**
   * Null if it can be replayed (and then, unless a dry run, counts one more delivery and puts it in
   * the envelope), else why not.
   */
  private Refusal lessonRequested(ObjectNode event, boolean dryRun) {
    JsonNode payload = event.path("payload");
    UUID lessonId;
    try {
      lessonId = UUID.fromString(payload.path("lessonId").asString(""));
    } catch (IllegalArgumentException e) {
      return Refusal.skip("payload has no lessonId");
    }
    int revision = payload.path("revision").asInt(-1);
    Optional<LessonRepository.State> state = lessons.state(lessonId);
    if (state.isEmpty()) {
      return Refusal.skip("lesson no longer exists (its course was outlined again)");
    }
    LessonRepository.State s = state.get();
    if (s.revision() != revision) {
      return Refusal.skip(
          "superseded: the lesson is at revision " + s.revision() + ", the record is " + revision);
    }
    if (!"QUEUED".equals(s.status())) {
      return Refusal.skip(
          "lesson is "
              + s.status()
              + ("FAILED".equals(s.status())
                  ? ": its failure was already reported, so replay cannot reopen it; regenerate the"
                      + " lesson instead"
                  : ""));
    }
    if (s.attempts() >= maxAttempts) {
      return Refusal.exhausted(
          "attempts exhausted: the lesson has had "
              + s.attempts()
              + " deliveries (max "
              + maxAttempts
              + "); the sweeper fails it");
    }
    if (!dryRun) {
      Optional<Integer> attempt = lessons.requeue(lessonId, revision, maxAttempts);
      if (attempt.isEmpty()) {
        return Refusal.skip("lesson changed while replaying");
      }
      event.put("attempt", attempt.get());
    }
    return null;
  }

  private Optional<ObjectNode> envelope(DlqRecord r) {
    if (r.value() == null) {
      return Optional.empty();
    }
    try {
      JsonNode node = json.readTree(r.value());
      if (node instanceof ObjectNode obj
          && validUuid(obj.path("jobId").asString(""))
          && validUuid(obj.path("eventId").asString(""))) {
        return Optional.of(obj);
      }
    } catch (JacksonException e) {
      // not JSON
    }
    return Optional.empty();
  }

  private Optional<UUID> envelopeJobId(DlqRecord r) {
    return envelope(r).map(e -> UUID.fromString(e.get("jobId").asString()));
  }

  private static boolean validUuid(String s) {
    try {
      UUID.fromString(s);
      return true;
    } catch (IllegalArgumentException e) {
      return false;
    }
  }

  private static Item item(DlqRecord r, UUID jobId, Action action, String reason) {
    return new Item(
        r.topic(),
        r.partition(),
        r.offset(),
        r.sourceTopic(),
        jobId,
        r.header("error_class"),
        r.header("error_message"),
        r.header("attempts"),
        r.header("first_failed_at"),
        action,
        reason);
  }
}
