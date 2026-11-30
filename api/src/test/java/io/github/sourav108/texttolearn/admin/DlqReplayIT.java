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
    for (JsonNode item : report.get("records")) {
      if (item.get("dlqTopic").asString().equals(at.topic())
          && item.get("partition").asInt() == at.partition()
          && item.get("offset").asLong() == at.offset()) {
        return item;
      }
    }
    throw new AssertionError("no item for " + at + " in " + report);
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

  @Test
  void aRecordThatIsNotAnEnvelopeIsSkipped() {
    RecordMetadata poison = deadLetter(Topics.COURSE_OUTLINED, "k", "not json at all");

    JsonNode report = api.body(replay(admin, "topic=course.outlined.dlq"));
    assertThat(itemAt(report, poison).get("action").asString()).isEqualTo("SKIPPED");
    assertThat(itemAt(report, poison).get("reason").asString()).startsWith("not an event envelope");
  }
}
