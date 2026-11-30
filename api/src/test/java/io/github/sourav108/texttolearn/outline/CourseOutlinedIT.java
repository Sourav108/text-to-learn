package io.github.sourav108.texttolearn.outline;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sourav108.texttolearn.event.EventSchemas;
import io.github.sourav108.texttolearn.event.Topics;
import io.github.sourav108.texttolearn.support.Api;
import io.github.sourav108.texttolearn.support.Await;
import io.github.sourav108.texttolearn.support.IntegrationTest;
import io.github.sourav108.texttolearn.support.KafkaTestClient;
import io.github.sourav108.texttolearn.support.TestJwts;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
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

/** The API's side of the outline step; the test plays the worker by producing course.outlined. */
@IntegrationTest
class CourseOutlinedIT {

  private static final Duration TIMEOUT = Duration.ofSeconds(20);
  private static final String API_GROUP = "ttl-api";

  /** contracts/examples/events/course.outlined.valid.json: 3 modules with 3 + 3 + 4 lessons. */
  private static final int FIXTURE_LESSONS = 10;

  @Value("${local.server.port}")
  private int port;

  @Autowired private JsonMapper json;
  @Autowired private JdbcClient jdbc;
  @Autowired private KafkaTestClient kafka;
  @Autowired private EventSchemas schemas;

  private Api api;
  private String alice;
  private String topic;

  @BeforeEach
  void setUp() {
    api = new Api(port, json);
    alice = TestJwts.valid("auth0|alice-" + UUID.randomUUID());
    topic = "Outline step " + UUID.randomUUID();
  }

  private record Requested(UUID jobId, UUID courseId) {}

  /** POST /courses and wait for its course.requested to reach Kafka (the relay published it). */
  private Requested request(String token) {
    JsonNode body = api.body(api.postCourse(token, UUID.randomUUID().toString(), topic));
    Requested r =
        new Requested(
            UUID.fromString(body.get("jobId").asString()),
            UUID.fromString(body.get("courseId").asString()));
    kafka.await(
        Topics.COURSE_REQUESTED,
        rec ->
            r.courseId().toString().equals(rec.key()) && rec.value().contains(r.jobId().toString()),
        1,
        TIMEOUT);
    return r;
  }

  private ObjectNode outlinedOk(Requested r) throws IOException {
    ObjectNode event =
        (ObjectNode)
            json.readTree(
                Files.readString(
                    Path.of(System.getProperty("contracts.dir"))
                        .resolve("examples/events/course.outlined.valid.json")));
    event.put("eventId", UUID.randomUUID().toString());
    event.put("jobId", r.jobId().toString());
    event.put("courseId", r.courseId().toString());
    return event;
  }

  private ObjectNode outlinedFailed(Requested r) throws IOException {
    ObjectNode event = outlinedOk(r);
    ObjectNode payload = (ObjectNode) event.get("payload");
    payload.remove("outline");
    payload.put("status", "FAILED");
    payload.putObject("error").put("class", "PROVIDER_ERROR").put("message", "boom");
    return event;
  }

  private RecordMetadata send(Requested r, JsonNode event) {
    return kafka.produce(
        Topics.COURSE_OUTLINED, r.courseId().toString(), json.writeValueAsString(event));
  }

  @Test
  void anOutlineCreatesQueuedLessonsAndFansOutOneLessonRequestedEach() throws IOException {
    Requested r = request(alice);
    send(r, outlinedOk(r));

    Await.until("job GENERATING", () -> "GENERATING".equals(jobStatus(r.jobId())));
    JsonNode job = api.body(api.get("/jobs/" + r.jobId(), alice));
    assertThat(job.get("totalLessons").asInt()).isEqualTo(FIXTURE_LESSONS);
    assertThat(job.get("doneLessons").asInt()).isZero();

    JsonNode course = api.body(api.get("/courses/" + r.courseId(), alice));
    assertThat(course.get("status").asString()).isEqualTo("GENERATING");
    assertThat(course.get("title").asString()).isEqualTo("Introduction to Kafka");
    assertThat(course.get("modules")).hasSize(3);
    assertThat(course.at("/modules/2/lessons")).hasSize(4);
    assertThat(course.at("/modules/2/lessons/3/title").asString()).isEqualTo("Rebalancing");
    assertThat(course.at("/modules/0/videoQuery").asString())
        .isEqualTo("kafka topics partitions explained");
    Set<String> lessonIds = new HashSet<>();
    for (JsonNode module : course.get("modules")) {
      for (JsonNode lesson : module.get("lessons")) {
        assertThat(lesson.get("status").asString()).isEqualTo("QUEUED");
        lessonIds.add(lesson.get("id").asString());
      }
    }
    assertThat(lessonIds).hasSize(FIXTURE_LESSONS);
    assertThat(
            jdbc.sql(
                    "SELECT count(*) FROM lessons WHERE course_id = :c AND attempts = 1"
                        + " AND queued_at IS NOT NULL")
                .param("c", r.courseId())
                .query(Integer.class)
                .single())
        .isEqualTo(FIXTURE_LESSONS);

    // One outbox row per lesson, keyed by lesson id: the same count as the lessons.
    List<Map<String, Object>> rows =
        jdbc.sql(
                "SELECT msg_key, payload::text AS payload FROM outbox"
                    + " WHERE topic = 'lesson.requested' AND payload ->> 'jobId' = :job")
            .param("job", r.jobId().toString())
            .query()
            .listOfRows();
    assertThat(rows).hasSize(FIXTURE_LESSONS);
    Set<String> keys = new HashSet<>();
    for (Map<String, Object> row : rows) {
      JsonNode event = json.readTree((String) row.get("payload"));
      assertThat(schemas.validate(Topics.LESSON_REQUESTED, event)).isEmpty();
      assertThat(event.at("/payload/lessonId").asString()).isEqualTo(row.get("msg_key"));
      assertThat(event.at("/payload/courseTitle").asString()).isEqualTo("Introduction to Kafka");
      assertThat(event.at("/payload/isRegeneration").asBoolean()).isFalse();
      assertThat(event.get("courseId").asString()).isEqualTo(r.courseId().toString());
      keys.add((String) row.get("msg_key"));
    }
    assertThat(keys).isEqualTo(lessonIds);

    // Siblings are the other lessons of the same module.
    JsonNode rebalancing =
        rows.stream()
            .map(row -> json.readTree((String) row.get("payload")))
            .filter(e -> e.at("/payload/lessonTitle").asString().equals("Rebalancing"))
            .findFirst()
            .orElseThrow();
    assertThat(rebalancing.at("/payload/moduleTitle").asString()).isEqualTo("Consuming messages");
    assertThat(rebalancing.at("/payload/siblingLessonTitles").valueStream().map(JsonNode::asString))
        .containsExactly("Consumer basics", "Consumer groups", "Offsets and commits");

    // The relay publishes them, keyed by lesson id.
    List<ConsumerRecord<String, String>> published =
        kafka.await(
            Topics.LESSON_REQUESTED,
            rec -> lessonIds.contains(rec.key()),
            FIXTURE_LESSONS,
            TIMEOUT);
    assertThat(published).extracting(ConsumerRecord::key).containsExactlyInAnyOrderElementsOf(keys);
  }

  @Test
  void aDuplicateOutlineChangesNoRows() throws IOException {
    Requested r = request(alice);
    ObjectNode event = outlinedOk(r);
    send(r, event);
    Await.until("job GENERATING", () -> "GENERATING".equals(jobStatus(r.jobId())));
    String before = snapshot(r);

    // The same event redelivered, and the same outline under a new eventId.
    RecordMetadata redelivered = send(r, event);
    RecordMetadata again = send(r, outlinedOk(r));
    kafka.awaitCommitted(API_GROUP, redelivered, TIMEOUT);
    kafka.awaitCommitted(API_GROUP, again, TIMEOUT);

    assertThat(snapshot(r)).isEqualTo(before);
  }

  @Test
  void aFailedOutlineFailsTheJobAndCourseAndTheNextRequestRetries() throws IOException {
    Requested r = request(alice);
    send(r, outlinedFailed(r));

    Await.until("job FAILED", () -> "FAILED".equals(jobStatus(r.jobId())));
    JsonNode job = api.body(api.get("/jobs/" + r.jobId(), alice));
    assertThat(job.get("error").asString()).isEqualTo("PROVIDER_ERROR: boom");
    assertThat(job.get("finishedAt").isNull()).isFalse();
    JsonNode course = api.body(api.get("/courses/" + r.courseId(), alice));
    assertThat(course.get("status").asString()).isEqualTo("FAILED");
    assertThat(course.get("modules")).isEmpty();

    // A late OK outline for the failed job is stale: ignored.
    RecordMetadata late = send(r, outlinedOk(r));
    kafka.awaitCommitted(API_GROUP, late, TIMEOUT);
    assertThat(jobStatus(r.jobId())).isEqualTo("FAILED");
    assertThat(moduleCount(r.courseId())).isZero();

    String bob = TestJwts.valid("auth0|bob-" + UUID.randomUUID());
    Requested retry = request(bob);
    assertThat(retry.courseId()).isEqualTo(r.courseId());
    assertThat(retry.jobId()).isNotEqualTo(r.jobId());
    assertThat(api.body(api.get("/courses/" + r.courseId(), alice)).get("currentJobId").asString())
        .isEqualTo(retry.jobId().toString());
  }

  @Test
  void anUnknownSchemaVersionGoesStraightToTheDlqAndIsCommitted() throws IOException {
    Requested r = request(alice);
    ObjectNode event = outlinedOk(r);
    event.put("schemaVersion", 99);
    String eventId = event.get("eventId").asString();

    RecordMetadata sent = send(r, event);

    ConsumerRecord<String, String> dead =
        kafka
            .await(
                Topics.dlq(Topics.COURSE_OUTLINED),
                rec -> rec.value() != null && rec.value().contains(eventId),
                1,
                TIMEOUT)
            .getFirst();
    assertThat(dead.key()).isEqualTo(r.courseId().toString());
    assertThat(KafkaTestClient.header(dead, "error_class")).isEqualTo("UNKNOWN_SCHEMA_VERSION");
    assertThat(KafkaTestClient.header(dead, "error_message")).contains("99");
    assertThat(KafkaTestClient.header(dead, "attempts")).isEqualTo("1");
    assertThat(KafkaTestClient.header(dead, "first_failed_at")).isNotBlank();
    // Provenance, as on the worker's DLQ records: replay reads the same headers everywhere.
    assertThat(KafkaTestClient.header(dead, "source_topic")).isEqualTo(Topics.COURSE_OUTLINED);
    assertThat(KafkaTestClient.header(dead, "source_partition"))
        .isEqualTo(String.valueOf(sent.partition()));
    assertThat(KafkaTestClient.header(dead, "source_offset"))
        .isEqualTo(String.valueOf(sent.offset()));
    kafka.awaitCommitted(API_GROUP, sent, TIMEOUT);
    assertThat(jobStatus(r.jobId())).isEqualTo("OUTLINING");
    assertThat(moduleCount(r.courseId())).isZero();
  }

  @Test
  void anEventThatViolatesItsContractGoesToTheDlq() throws IOException {
    Requested r = request(alice);
    ObjectNode event = outlinedOk(r);
    ((ObjectNode) event.get("payload")).remove("outline"); // OK without an outline
    String eventId = event.get("eventId").asString();

    send(r, event);
    RecordMetadata garbage =
        kafka.produce(Topics.COURSE_OUTLINED, r.courseId().toString(), "not json " + eventId);

    ConsumerRecord<String, String> invalid =
        kafka
            .await(
                Topics.dlq(Topics.COURSE_OUTLINED),
                rec ->
                    rec.value() != null
                        && rec.value().startsWith("{")
                        && rec.value().contains(eventId),
                1,
                TIMEOUT)
            .getFirst();
    assertThat(KafkaTestClient.header(invalid, "error_class")).isEqualTo("INVALID_EVENT");
    ConsumerRecord<String, String> notJson =
        kafka
            .await(
                Topics.dlq(Topics.COURSE_OUTLINED),
                rec -> ("not json " + eventId).equals(rec.value()),
                1,
                TIMEOUT)
            .getFirst();
    assertThat(KafkaTestClient.header(notJson, "error_class")).isEqualTo("INVALID_EVENT");
    kafka.awaitCommitted(API_GROUP, garbage, TIMEOUT);
    assertThat(jobStatus(r.jobId())).isEqualTo("OUTLINING");
  }

  /** Every row the outline step can touch for this course, as one comparable string. */
  private String snapshot(Requested r) {
    String job =
        jdbc.sql(
                "SELECT status || ':' || total_lessons || ':' || done_lessons || ':'"
                    + " || coalesce(started_at::text, '') FROM jobs WHERE id = :id")
            .param("id", r.jobId())
            .query(String.class)
            .single();
    String course =
        jdbc.sql("SELECT status || ':' || title || ':' || updated_at FROM courses WHERE id = :id")
            .param("id", r.courseId())
            .query(String.class)
            .single();
    List<String> modules =
        jdbc.sql("SELECT id::text FROM modules WHERE course_id = :id ORDER BY id")
            .param("id", r.courseId())
            .query(String.class)
            .list();
    List<String> lessons =
        jdbc.sql(
                "SELECT id || ':' || status || ':' || attempts || ':' || updated_at FROM lessons"
                    + " WHERE course_id = :id ORDER BY id")
            .param("id", r.courseId())
            .query(String.class)
            .list();
    int outboxRows =
        jdbc.sql("SELECT count(*) FROM outbox WHERE payload ->> 'courseId' = :id")
            .param("id", r.courseId().toString())
            .query(Integer.class)
            .single();
    return String.join("|", job, course, modules.toString(), lessons.toString(), "" + outboxRows);
  }

  private String jobStatus(UUID jobId) {
    return jdbc.sql("SELECT status FROM jobs WHERE id = :id")
        .param("id", jobId)
        .query(String.class)
        .single();
  }

  private int moduleCount(UUID courseId) {
    return jdbc.sql("SELECT count(*) FROM modules WHERE course_id = :id")
        .param("id", courseId)
        .query(Integer.class)
        .single();
  }
}
