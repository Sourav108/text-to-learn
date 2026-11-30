package io.github.sourav108.texttolearn.admin;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sourav108.texttolearn.event.Topics;
import io.github.sourav108.texttolearn.support.Api;
import io.github.sourav108.texttolearn.support.Await;
import io.github.sourav108.texttolearn.support.GeneratingCourse;
import io.github.sourav108.texttolearn.support.IntegrationTest;
import io.github.sourav108.texttolearn.support.KafkaTestClient;
import io.github.sourav108.texttolearn.support.TestJwts;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * {@code POST /admin/dlq/replay}. Each test starts a course with 10 QUEUED lessons, writes DLQ
 * records by hand (as the worker or the API's error handler would), and replays them.
 */
@IntegrationTest
class DlqReplayIT {

  private static final Duration TIMEOUT = Duration.ofSeconds(20);

  @Value("${local.server.port}")
  private int port;

  @Autowired private JsonMapper json;
  @Autowired private JdbcClient jdbc;
  @Autowired private KafkaTestClient kafka;

  private Api api;
  private GeneratingCourse course;
  private String admin;

  @BeforeEach
  void startGenerating() {
    api = new Api(port, json);
    course = GeneratingCourse.start(api, json, kafka, jdbc);
    admin = TestJwts.withPermissions("auth0|admin-" + UUID.randomUUID(), "admin:dlq");
  }

  /** Dead-letters {@code event} on {@code source}'s DLQ, with the worker's provenance headers. */
  private RecordMetadata deadLetter(String source, String key, String value) {
    return kafka.produce(
        Topics.dlq(source),
        key,
        value,
        Map.of(
            "error_class", "PROVIDER_ERROR",
            "error_message", "fake: injected provider failure",
            "attempts", "3",
            "first_failed_at", "2026-11-30T10:00:00Z",
            "source_topic", source,
            "traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"));
  }

  private HttpResponse<String> replay(String token, String query) {
    return api.postRaw("/admin/dlq/replay?" + query, token, null, "");
  }

  private JsonNode replayJob(boolean dryRun) {
    HttpResponse<String> response = replay(admin, "jobId=" + course.jobId() + "&dryRun=" + dryRun);
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    return api.body(response);
  }

  private static JsonNode itemAt(JsonNode report, RecordMetadata at) {
    return itemAt(report, at.topic(), at.partition(), at.offset());
  }

  private static JsonNode itemAt(JsonNode report, ConsumerRecord<?, ?> at) {
    return itemAt(report, at.topic(), at.partition(), at.offset());
  }

  private static JsonNode itemAt(JsonNode report, String topic, int partition, long offset) {
    for (JsonNode item : report.get("records")) {
      if (item.get("dlqTopic").asString().equals(topic)
          && item.get("partition").asInt() == partition
          && item.get("offset").asLong() == offset) {
        return item;
      }
    }
    throw new AssertionError(
        "no item for " + topic + "/" + partition + "@" + offset + " in " + report);
  }

  /** The {@code count} records on {@code dlq} that carry {@code eventId}, oldest first. */
  private List<ConsumerRecord<String, String>> dlqRecordsOf(String dlq, String eventId, int count) {
    return kafka.await(dlq, r -> r.value().contains(eventId), count, TIMEOUT);
  }

  private int replaysOf(String eventId) {
    return jdbc.sql("SELECT count(*) FROM dlq_replays WHERE event_id = :e::uuid")
        .param("e", eventId)
        .query(Integer.class)
        .single();
  }

  private String lesson(UUID id) {
    return jdbc.sql("SELECT status || ':' || attempts FROM lessons WHERE id = :id")
        .param("id", id)
        .query(String.class)
        .single();
  }

  @Test
  void needsTheAdminPermission() {
    assertThat(replay(null, "dryRun=true").statusCode()).isEqualTo(401);
    assertThat(replay(course.token(), "dryRun=true").statusCode()).isEqualTo(403);
    String other = TestJwts.withPermissions("auth0|other-" + UUID.randomUUID(), "read:courses");
    assertThat(replay(other, "dryRun=true").statusCode()).isEqualTo(403);
    assertThat(replay(admin, "jobId=" + UUID.randomUUID()).statusCode()).isEqualTo(200);
  }

  @Test
  void rejectsATopicWithoutADlq() {
    HttpResponse<String> response = replay(admin, "topic=course.something");
    assertThat(response.statusCode()).isEqualTo(400);
    assertThat(response.body()).contains("topic must be one of");
  }

  @Test
  void aDeadLetteredResultIsReportedByADryRunThenReplayedOnceAndApplied() {
    UUID lesson = course.lessons().getFirst();
    RecordMetadata dead =
        deadLetter(
            Topics.LESSON_COMPLETED,
            course.courseId().toString(),
            json.writeValueAsString(course.succeeded(json, lesson)));

    // Dry run is the default: nothing changes.
    JsonNode dry = api.body(replay(admin, "jobId=" + course.jobId()));
    assertThat(dry.get("dryRun").asBoolean()).isTrue();
    assertThat(dry.get("records")).hasSize(1);
    JsonNode item = itemAt(dry, dead);
    assertThat(item.get("action").asString()).isEqualTo("WOULD_REPLAY");
    assertThat(item.get("sourceTopic").asString()).isEqualTo(Topics.LESSON_COMPLETED);
    assertThat(item.get("errorClass").asString()).isEqualTo("PROVIDER_ERROR");
    assertThat(item.get("attempts").asString()).isEqualTo("3");
    assertThat(
            jdbc.sql("SELECT count(*) FROM dlq_replays WHERE job_id = :j")
                .param("j", course.jobId())
                .query(Integer.class)
                .single())
        .isZero();
    assertThat(lesson(lesson)).isEqualTo("QUEUED:1");

    JsonNode real = replayJob(false);
    assertThat(itemAt(real, dead).get("action").asString()).isEqualTo("REPLAYED");
    Await.until("lesson applied", () -> lesson(lesson).startsWith("SUCCEEDED"));
    ConsumerRecord<String, String> republished =
        kafka
            .await(
                Topics.LESSON_COMPLETED,
                r ->
                    (dead.topic() + "/" + dead.partition() + "@" + dead.offset())
                        .equals(KafkaTestClient.header(r, "replayed_from")),
                1,
                TIMEOUT)
            .getFirst();
    assertThat(republished.key()).isEqualTo(course.courseId().toString());
    assertThat(KafkaTestClient.header(republished, "traceparent")).startsWith("00-0af7651916");

    JsonNode again = replayJob(false);
    assertThat(itemAt(again, dead).get("action").asString()).isEqualTo("ALREADY_REPLAYED");
    assertThat(
            jdbc.sql("SELECT replayed_by FROM dlq_replays WHERE job_id = :j")
                .param("j", course.jobId())
                .query(String.class)
                .single())
        .startsWith("auth0|admin-");
  }

  @Test
  void aTaskForAStillQueuedLessonIsReplayedAsOneMoreDelivery() {
    UUID lesson = course.lessons().get(1);
    RecordMetadata dead =
        deadLetter(
            Topics.LESSON_REQUESTED,
            lesson.toString(),
            json.writeValueAsString(course.requested(json, lesson)));

    JsonNode real = replayJob(false);
    assertThat(itemAt(real, dead).get("action").asString()).isEqualTo("REPLAYED");
    assertThat(lesson(lesson)).isEqualTo("QUEUED:2");
    ConsumerRecord<String, String> task =
        kafka
            .await(
                Topics.LESSON_REQUESTED,
                r ->
                    lesson.toString().equals(r.key())
                        && KafkaTestClient.header(r, "replayed_from") != null,
                1,
                TIMEOUT)
            .getFirst();
    assertThat(json.readTree(task.value()).get("attempt").asInt()).isEqualTo(2);
  }

  @Test
  void tasksThatNoLongerFitTheStateAreSkippedWithTheReason() {
    UUID done = course.lessons().get(2);
    UUID failed = course.lessons().get(3);
    jdbc.sql(
            """
            UPDATE lessons SET status = 'FAILED', last_error = 'PROVIDER_ERROR: x'
            WHERE id = :id
            """)
        .param("id", failed)
        .update();
    RecordMetadata sent =
        kafka.produce(
            Topics.LESSON_COMPLETED,
            course.courseId().toString(),
            json.writeValueAsString(course.succeeded(json, done)));
    kafka.awaitCommitted("ttl-api", sent, TIMEOUT);

    RecordMetadata doneTask =
        deadLetter(
            Topics.LESSON_REQUESTED,
            done.toString(),
            json.writeValueAsString(course.requested(json, done)));
    RecordMetadata failedTask =
        deadLetter(
            Topics.LESSON_REQUESTED,
            failed.toString(),
            json.writeValueAsString(course.requested(json, failed)));
    ObjectNode oldRevision = course.requested(json, course.lessons().get(4));
    ((ObjectNode) oldRevision.get("payload")).put("revision", 5);
    RecordMetadata staleTask =
        deadLetter(
            Topics.LESSON_REQUESTED,
            course.lessons().get(4).toString(),
            json.writeValueAsString(oldRevision));
    RecordMetadata outline =
        deadLetter(
            Topics.COURSE_REQUESTED,
            course.courseId().toString(),
            json.writeValueAsString(course.fixture(json, "course.requested")));

    JsonNode report = replayJob(false);
    assertThat(itemAt(report, doneTask).get("action").asString()).isEqualTo("SKIPPED");
    assertThat(itemAt(report, doneTask).get("reason").asString()).isEqualTo("lesson is SUCCEEDED");
    assertThat(itemAt(report, failedTask).get("reason").asString())
        .contains("lesson is FAILED")
        .contains("regenerate");
    assertThat(itemAt(report, staleTask).get("reason").asString()).startsWith("superseded");
    assertThat(itemAt(report, outline).get("reason").asString()).startsWith("job is GENERATING");
    assertThat(lesson(failed)).isEqualTo("FAILED:1");
    assertThat(
            jdbc.sql("SELECT count(*) FROM dlq_replays WHERE job_id = :j")
                .param("j", course.jobId())
                .query(Integer.class)
                .single())
        .isZero();
  }

  /**
   * A poisoned result (a content version this API cannot store) is dead-lettered by the API itself
   * every time it is replayed, each time at a new offset. Replay must stop after max-attempts (3)
   * deliveries of the event, the original plus two replays, however often it is called.
   */
  @Test
  void aPoisonedRecordStopsLoopingDlqToSourceOnceItsAttemptsAreUsed() {
    UUID lesson = course.lessons().get(5);
    ObjectNode poison = course.succeeded(json, lesson);
    ((ObjectNode) poison.get("payload")).put("contentSchemaVersion", 99);
    String eventId = poison.get("eventId").asString();
    String dlq = Topics.dlq(Topics.LESSON_COMPLETED);
    deadLetter(
        Topics.LESSON_COMPLETED, course.courseId().toString(), json.writeValueAsString(poison));

    // Delivery 2: replayed, and the API's consumer dead-letters it again at a new offset.
    List<ConsumerRecord<String, String>> dead = dlqRecordsOf(dlq, eventId, 1);
    assertThat(itemAt(replayJob(false), dead.get(0)).get("action").asString())
        .isEqualTo("REPLAYED");
    dead = dlqRecordsOf(dlq, eventId, 2);
    assertThat(KafkaTestClient.header(dead.get(1), "consumer")).isEqualTo("api");

    // Delivery 3: the new DLQ record is replayed once more, and dead-lettered again.
    JsonNode second = replayJob(false);
    assertThat(itemAt(second, dead.get(0)).get("action").asString()).isEqualTo("ALREADY_REPLAYED");
    assertThat(itemAt(second, dead.get(1)).get("action").asString()).isEqualTo("REPLAYED");
    dead = dlqRecordsOf(dlq, eventId, 3);

    // Attempts used: the third DLQ record is never replayed, by a dry run or a real one.
    for (boolean dryRun : new boolean[] {true, false, false}) {
      JsonNode item = itemAt(replayJob(dryRun), dead.get(2));
      assertThat(item.get("action").asString()).isEqualTo("EXHAUSTED");
      assertThat(item.get("reason").asString()).contains(eventId).contains("3 deliveries (max 3)");
    }
    assertThat(replaysOf(eventId)).isEqualTo(2);
    assertThat(lesson(lesson)).isEqualTo("QUEUED:1");
  }

  @Test
  void aTaskIsNotReplayedOnceItsLessonHasUsedItsAttempts() {
    UUID lesson = course.lessons().get(6);
    String task = json.writeValueAsString(course.requested(json, lesson));
    String eventId = json.readTree(task).get("eventId").asString();

    // The worker dead-letters the task after each delivery; two replays, then the bound.
    RecordMetadata first = deadLetter(Topics.LESSON_REQUESTED, lesson.toString(), task);
    assertThat(itemAt(replayJob(false), first).get("action").asString()).isEqualTo("REPLAYED");
    RecordMetadata second = deadLetter(Topics.LESSON_REQUESTED, lesson.toString(), task);
    assertThat(itemAt(replayJob(false), second).get("action").asString()).isEqualTo("REPLAYED");
    assertThat(lesson(lesson)).isEqualTo("QUEUED:3");
    RecordMetadata third = deadLetter(Topics.LESSON_REQUESTED, lesson.toString(), task);
    assertThat(itemAt(replayJob(false), third).get("action").asString()).isEqualTo("EXHAUSTED");
    assertThat(lesson(lesson)).isEqualTo("QUEUED:3");
    assertThat(replaysOf(eventId)).isEqualTo(2);

    // A different event for the same lesson (e.g. the sweeper's re-enqueue) is bound by the
    // lesson's own delivery count, which the sweeper's re-enqueues also raise.
    RecordMetadata fresh =
        deadLetter(
            Topics.LESSON_REQUESTED,
            lesson.toString(),
            json.writeValueAsString(course.requested(json, lesson)));
    JsonNode item = itemAt(replayJob(false), fresh);
    assertThat(item.get("action").asString()).isEqualTo("EXHAUSTED");
    assertThat(item.get("reason").asString()).contains("the lesson has had 3 deliveries");
    assertThat(lesson(lesson)).isEqualTo("QUEUED:3");
  }

  @Test
  void anOutlineTaskIsNotReplayedPastMaxAttempts() {
    jdbc.sql("UPDATE jobs SET status = 'OUTLINING' WHERE id = :j")
        .param("j", course.jobId())
        .update();
    ObjectNode atTwo = course.fixture(json, "course.requested").put("attempt", 2);
    ObjectNode atThree = course.fixture(json, "course.requested").put("attempt", 3);
    RecordMetadata two =
        deadLetter(
            Topics.COURSE_REQUESTED, course.courseId().toString(), json.writeValueAsString(atTwo));
    RecordMetadata three =
        deadLetter(
            Topics.COURSE_REQUESTED,
            course.courseId().toString(),
            json.writeValueAsString(atThree));

    JsonNode report = replayJob(true);
    assertThat(itemAt(report, two).get("action").asString()).isEqualTo("WOULD_REPLAY");
    assertThat(itemAt(report, three).get("action").asString()).isEqualTo("EXHAUSTED");
    assertThat(itemAt(report, three).get("reason").asString()).contains("attempt 3 (max 3)");
  }

  @Test
  void aRecordThatIsNotAnEnvelopeIsSkipped() {
    RecordMetadata poison = deadLetter(Topics.COURSE_OUTLINED, "k", "not json at all");

    JsonNode report = api.body(replay(admin, "topic=course.outlined.dlq"));
    assertThat(itemAt(report, poison).get("action").asString()).isEqualTo("SKIPPED");
    assertThat(itemAt(report, poison).get("reason").asString()).startsWith("not an event envelope");
  }
}
