package io.github.sourav108.texttolearn.lesson;

import static org.assertj.core.api.Assertions.assertThat;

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
import java.util.List;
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
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * The API's side of the lesson step. The test plays the worker: it produces the outline fixture (10
 * lessons), then {@code lesson.completed} events by hand.
 */
@IntegrationTest
class LessonCompletedIT {

  private static final Duration TIMEOUT = Duration.ofSeconds(20);
  private static final String API_GROUP = "ttl-api";
  private static final int FIXTURE_LESSONS = 10;

  @Value("${local.server.port}")
  private int port;

  @Autowired private JsonMapper json;
  @Autowired private JdbcClient jdbc;
  @Autowired private KafkaTestClient kafka;

  private Api api;
  private String alice;
  private UUID jobId;
  private UUID courseId;
  private List<UUID> lessons;

  @BeforeEach
  void startGenerating() throws IOException {
    api = new Api(port, json);
    alice = TestJwts.valid("auth0|alice-" + UUID.randomUUID());
    String topic = "Lesson step " + UUID.randomUUID();
    JsonNode body = api.body(api.postCourse(alice, UUID.randomUUID().toString(), topic));
    jobId = UUID.fromString(body.get("jobId").asString());
    courseId = UUID.fromString(body.get("courseId").asString());
    kafka.await(
        Topics.COURSE_REQUESTED,
        rec -> courseId.toString().equals(rec.key()) && rec.value().contains(jobId.toString()),
        1,
        TIMEOUT);

    ObjectNode outlined = fixture("course.outlined");
    kafka.produce(Topics.COURSE_OUTLINED, courseId.toString(), json.writeValueAsString(outlined));
    Await.until("job GENERATING", () -> "GENERATING".equals(jobStatus()));
    lessons =
        jdbc.sql(
                """
                SELECT l.id FROM lessons l JOIN modules m ON m.id = l.module_id
                WHERE l.course_id = :c ORDER BY m.position, l.position
                """)
            .param("c", courseId)
            .query(UUID.class)
            .list();
    assertThat(lessons).hasSize(FIXTURE_LESSONS);
  }

  private ObjectNode fixture(String type) throws IOException {
    ObjectNode event =
        (ObjectNode)
            json.readTree(
                Files.readString(
                    Path.of(System.getProperty("contracts.dir"))
                        .resolve("examples/events/" + type + ".valid.json")));
    event.put("eventId", UUID.randomUUID().toString());
    event.put("jobId", jobId.toString());
    event.put("courseId", courseId.toString());
    return event;
  }

  private ObjectNode succeeded(UUID lessonId) throws IOException {
    ObjectNode event = fixture("lesson.completed");
    ((ObjectNode) event.get("payload")).put("lessonId", lessonId.toString());
    return event;
  }

  private ObjectNode failed(UUID lessonId) throws IOException {
    ObjectNode event = succeeded(lessonId);
    ObjectNode payload = (ObjectNode) event.get("payload");
    payload.remove("content");
    payload.put("status", "FAILED");
    payload.putObject("error").put("class", "INVALID_SEMANTIC").put("message", "bad mcq");
    return event;
  }

  private RecordMetadata send(JsonNode event) {
    return kafka.produce(
        Topics.LESSON_COMPLETED, courseId.toString(), json.writeValueAsString(event));
  }

  @Test
  void everyLessonInCompletesTheJobAndTheCourseIsReady() throws IOException {
    for (int i = 0; i < FIXTURE_LESSONS - 1; i++) {
      send(succeeded(lessons.get(i)));
    }
    Await.until("9 lessons done", () -> doneLessons() == FIXTURE_LESSONS - 1);
    assertThat(jobStatus()).isEqualTo("GENERATING");
    assertThat(courseStatus()).isEqualTo("GENERATING");

    send(succeeded(lessons.getLast()));

    Await.until("job COMPLETED", () -> "COMPLETED".equals(jobStatus()));
    JsonNode job = api.body(api.get("/jobs/" + jobId, alice));
    assertThat(job.get("doneLessons").asInt()).isEqualTo(FIXTURE_LESSONS);
    assertThat(job.get("failedLessons").asInt()).isZero();
    assertThat(job.get("error").isNull()).isTrue();
    assertThat(job.get("finishedAt").isNull()).isFalse();
    assertThat(courseStatus()).isEqualTo("READY");

    JsonNode lesson = api.body(api.get("/lessons/" + lessons.getFirst(), alice));
    assertThat(lesson.get("status").asString()).isEqualTo("SUCCEEDED");
    assertThat(lesson.get("contentSchemaVersion").asInt()).isEqualTo(1);
    assertThat(lesson.at("/content/title").asString()).isEqualTo("Consumer groups");
    assertThat(lesson.at("/generatedBy/provider").asString()).isEqualTo("gemini");
    assertThat(lesson.at("/generatedBy/model").asString()).isEqualTo("gemini-flash");
  }

  /** Failover shows in usage; the lesson records the provider whose output was accepted. */
  @Test
  void aLessonRecordsTheProviderThatServedItAfterAFailover() throws IOException {
    ObjectNode event = succeeded(lessons.get(2));
    ArrayNode calls = ((ObjectNode) event.at("/payload/usage")).putArray("calls");
    calls.add(call("gemini", "gemini-flash-lite-001", "RATE_LIMITED"));
    calls.add(call("groq", "openai/gpt-oss-120b", "INVALID_SCHEMA"));
    calls.add(call("groq", "openai/gpt-oss-120b", "OK"));
    send(event);
    send(failed(lessons.get(3)));
    Await.until("2 results in", () -> doneLessons() == 1 && failedLessons() == 1);

    JsonNode served = api.body(api.get("/lessons/" + lessons.get(2), alice));
    assertThat(served.at("/generatedBy/provider").asString()).isEqualTo("groq");
    assertThat(served.at("/generatedBy/model").asString()).isEqualTo("openai/gpt-oss-120b");
    JsonNode failedLesson = api.body(api.get("/lessons/" + lessons.get(3), alice));
    assertThat(failedLesson.get("generatedBy").isNull()).isTrue();
  }

  private ObjectNode call(String provider, String model, String outcome) {
    ObjectNode c = json.createObjectNode();
    c.put("purpose", "LESSON").put("provider", provider).put("model", model);
    c.put("promptTokens", 10)
        .put("completionTokens", 20)
        .put("latencyMs", 30)
        .put("outcome", outcome);
    return c;
  }

  @Test
  void duplicateAndStaleResultsChangeNothing() throws IOException {
    ObjectNode first = succeeded(lessons.getFirst());
    send(first);
    Await.until("1 lesson done", () -> doneLessons() == 1);
    String before = snapshot();

    // The same event redelivered; the same lesson under a new eventId, and now as FAILED;
    // a result for an older revision; a lesson that does not exist; another course's lesson.
    ObjectNode stale = succeeded(lessons.get(1));
    ((ObjectNode) stale.get("payload")).put("revision", 7);
    ObjectNode otherCourse = succeeded(lessons.get(2));
    otherCourse.put("courseId", UUID.randomUUID().toString());
    List<RecordMetadata> sent =
        List.of(
            send(first),
            send(succeeded(lessons.getFirst())),
            send(failed(lessons.getFirst())),
            send(stale),
            send(succeeded(UUID.randomUUID())),
            kafka.produce(
                Topics.LESSON_COMPLETED,
                otherCourse.get("courseId").asString(),
                json.writeValueAsString(otherCourse)));
    sent.forEach(r -> kafka.awaitCommitted(API_GROUP, r, TIMEOUT));

    assertThat(snapshot()).isEqualTo(before);
  }

  @Test
  void someFailedLessonsMakeTheJobAndCoursePartial() throws IOException {
    send(failed(lessons.get(3)));
    send(failed(lessons.get(7)));
    for (int i = 0; i < FIXTURE_LESSONS; i++) {
      if (i != 3 && i != 7) {
        send(succeeded(lessons.get(i)));
      }
    }

    Await.until("job PARTIAL", () -> "PARTIAL".equals(jobStatus()));
    JsonNode job = api.body(api.get("/jobs/" + jobId, alice));
    assertThat(job.get("doneLessons").asInt()).isEqualTo(8);
    assertThat(job.get("failedLessons").asInt()).isEqualTo(2);
    assertThat(job.get("error").asString()).isEqualTo("2 of 10 lessons failed");
    assertThat(courseStatus()).isEqualTo("PARTIAL");
    assertThat(
            jdbc.sql("SELECT status || ':' || last_error FROM lessons WHERE id = :id")
                .param("id", lessons.get(3))
                .query(String.class)
                .single())
        .isEqualTo("FAILED:INVALID_SEMANTIC: bad mcq");

    // A PARTIAL course is kept: the next request for its topic joins it.
    String bob = TestJwts.valid("auth0|bob-" + UUID.randomUUID());
    String topic =
        jdbc.sql("SELECT topic_display FROM courses WHERE id = :id")
            .param("id", courseId)
            .query(String.class)
            .single();
    JsonNode joined = api.body(api.postCourse(bob, UUID.randomUUID().toString(), topic));
    assertThat(joined.get("deduplicated").asBoolean()).isTrue();
    assertThat(joined.get("jobId").asString()).isEqualTo(jobId.toString());
  }

  @Test
  void allLessonsFailedFailsTheJobAndCourseSoTheNextRequestRetries() throws IOException {
    for (UUID lesson : lessons) {
      send(failed(lesson));
    }

    Await.until("job FAILED", () -> "FAILED".equals(jobStatus()));
    JsonNode job = api.body(api.get("/jobs/" + jobId, alice));
    assertThat(job.get("failedLessons").asInt()).isEqualTo(FIXTURE_LESSONS);
    assertThat(job.get("error").asString()).isEqualTo("all 10 lessons failed");
    assertThat(courseStatus()).isEqualTo("FAILED");

    String topic =
        jdbc.sql("SELECT topic_display FROM courses WHERE id = :id")
            .param("id", courseId)
            .query(String.class)
            .single();
    JsonNode retry = api.body(api.postCourse(alice, UUID.randomUUID().toString(), topic));
    assertThat(retry.get("deduplicated").asBoolean()).isFalse();
    assertThat(retry.get("jobId").asString()).isNotEqualTo(jobId.toString());
  }

  @Test
  void anUnknownVersionOrUnsupportedContentGoesToTheDlq() throws IOException {
    ObjectNode unknown = succeeded(lessons.getFirst());
    unknown.put("schemaVersion", 2);
    ObjectNode futureContent = succeeded(lessons.get(1));
    ((ObjectNode) futureContent.get("payload")).put("contentSchemaVersion", 2);
    String unknownId = unknown.get("eventId").asString();
    String futureId = futureContent.get("eventId").asString();

    send(unknown);
    RecordMetadata last = send(futureContent);

    for (String[] want :
        List.of(
            new String[] {unknownId, "UNKNOWN_SCHEMA_VERSION"},
            new String[] {futureId, "INVALID_EVENT"})) {
      ConsumerRecord<String, String> dead =
          kafka
              .await(
                  Topics.dlq(Topics.LESSON_COMPLETED),
                  rec -> rec.value() != null && rec.value().contains(want[0]),
                  1,
                  TIMEOUT)
              .getFirst();
      assertThat(dead.key()).isEqualTo(courseId.toString());
      assertThat(KafkaTestClient.header(dead, "error_class")).isEqualTo(want[1]);
      assertThat(KafkaTestClient.header(dead, "attempts")).isEqualTo("1");
    }
    kafka.awaitCommitted(API_GROUP, last, TIMEOUT);
    assertThat(doneLessons()).isZero();
    assertThat(
            jdbc.sql("SELECT count(*) FROM lessons WHERE course_id = :c AND status = 'QUEUED'")
                .param("c", courseId)
                .query(Integer.class)
                .single())
        .isEqualTo(FIXTURE_LESSONS);
  }

  /** Every row a lesson result can touch, as one comparable string. */
  private String snapshot() {
    String job =
        jdbc.sql(
                "SELECT status || ':' || done_lessons || ':' || failed_lessons"
                    + " || ':' || coalesce(finished_at::text, '') FROM jobs WHERE id = :id")
            .param("id", jobId)
            .query(String.class)
            .single();
    List<String> rows =
        jdbc.sql(
                "SELECT id || ':' || status || ':' || revision || ':' || updated_at"
                    + " || ':' || coalesce(md5(content::text), '') FROM lessons"
                    + " WHERE course_id = :c ORDER BY id")
            .param("c", courseId)
            .query(String.class)
            .list();
    return job + "|" + courseStatus() + "|" + rows;
  }

  private String jobStatus() {
    return jdbc.sql("SELECT status FROM jobs WHERE id = :id")
        .param("id", jobId)
        .query(String.class)
        .single();
  }

  private String courseStatus() {
    return jdbc.sql("SELECT status FROM courses WHERE id = :id")
        .param("id", courseId)
        .query(String.class)
        .single();
  }

  private int doneLessons() {
    return jdbc.sql("SELECT done_lessons FROM jobs WHERE id = :id")
        .param("id", jobId)
        .query(Integer.class)
        .single();
  }

  private int failedLessons() {
    return jdbc.sql("SELECT failed_lessons FROM jobs WHERE id = :id")
        .param("id", jobId)
        .query(Integer.class)
        .single();
  }
}
