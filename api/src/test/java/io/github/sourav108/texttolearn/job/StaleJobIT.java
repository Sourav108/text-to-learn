package io.github.sourav108.texttolearn.job;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sourav108.texttolearn.event.Topics;
import io.github.sourav108.texttolearn.support.Api;
import io.github.sourav108.texttolearn.support.Await;
import io.github.sourav108.texttolearn.support.IntegrationTest;
import io.github.sourav108.texttolearn.support.KafkaTestClient;
import io.github.sourav108.texttolearn.support.SseClient;
import io.github.sourav108.texttolearn.support.SseClient.Event;
import io.github.sourav108.texttolearn.support.TestJwts;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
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
 * The stuck-job guard (no progress for {@code ttl.jobs.max-age}): no worker answers these topics,
 * so their jobs never finish on their own, as when a lesson result is lost. The tests age the job
 * instead of waiting an hour.
 */
@IntegrationTest
class StaleJobIT {

  private static final Duration TIMEOUT = Duration.ofSeconds(20);

  @Value("${local.server.port}")
  private int port;

  @Autowired private JsonMapper json;
  @Autowired private JdbcClient jdbc;
  @Autowired private KafkaTestClient kafka;
  @Autowired private JobProperties props;

  private Api api;
  private String alice;
  private String topic;
  private String jobId;
  private String courseId;

  @BeforeEach
  void requestACourseNobodyGenerates() {
    api = new Api(port, json);
    alice = TestJwts.valid("auth0|alice-" + UUID.randomUUID());
    topic = "Stuck " + UUID.randomUUID();
    JsonNode body = api.body(api.postCourse(alice, UUID.randomUUID().toString(), topic));
    jobId = body.get("jobId").asString();
    courseId = body.get("courseId").asString();
  }

  /** Moves only the job's creation back; its progress clock is left as it is. */
  private void age(Duration by) {
    jdbc.sql("UPDATE jobs SET created_at = now() - make_interval(secs => :secs) WHERE id = :id")
        .param("secs", by.toSeconds())
        .param("id", UUID.fromString(jobId))
        .update();
  }

  /** Waits until the relay has published course.requested and moved the job to OUTLINING. */
  private void pickedUp() {
    Await.until("job OUTLINING", () -> "OUTLINING".equals(stored("jobs", jobId)));
  }

  /** A job the relay published that has made no progress since: creation and progress both aged. */
  private void stalled(Duration by) {
    if (!"GENERATING".equals(stored("jobs", jobId))) {
      pickedUp();
    }
    age(by);
    lastProgress(by);
  }

  private boolean progressedInTheLastMinute() {
    return jdbc.sql(
            "SELECT last_progress_at > now() - interval '1 minute' FROM jobs WHERE id = :id")
        .param("id", UUID.fromString(jobId))
        .query(Boolean.class)
        .single();
  }

  private String stored(String table, String id) {
    return jdbc.sql("SELECT status FROM " + table + " WHERE id = :id")
        .param("id", UUID.fromString(id))
        .query(String.class)
        .single();
  }

  @Test
  void aJobInOutliningPublishedLongerAgoThanTheMaxAgeIsFailedWhenRead() {
    stalled(props.maxAge().plusMinutes(1));
    assertThat(stored("jobs", jobId)).isEqualTo("OUTLINING");

    JsonNode job = api.body(api.get("/jobs/" + jobId, alice));

    assertThat(job.get("status").asString()).isEqualTo("FAILED");
    assertThat(job.get("error").asString()).isEqualTo("TIMED_OUT: no progress for PT1H");
    assertThat(job.get("finishedAt").isNull()).isFalse();
    assertThat(stored("courses", courseId)).isEqualTo("FAILED");
  }

  @Test
  void aYoungerJobIsLeftAlone() {
    stalled(props.maxAge().minusMinutes(5));

    assertThat(api.body(api.get("/jobs/" + jobId, alice)).get("status").asString())
        .isIn("QUEUED", "OUTLINING");
    assertThat(api.body(api.get("/courses/" + courseId, alice)).get("status").asString())
        .isEqualTo("GENERATING");
  }

  @Test
  void readingTheCourseAlsoResolvesItsJob() {
    stalled(props.maxAge().plusMinutes(1));

    JsonNode course = api.body(api.get("/courses/" + courseId, alice));

    assertThat(course.get("status").asString()).isEqualTo("FAILED");
    assertThat(stored("jobs", jobId)).isEqualTo("FAILED");
  }

  @Test
  void aStreamOnAStaleJobGetsTheFailureAndEnds() {
    stalled(props.maxAge().plusMinutes(1));

    try (SseClient stream = SseClient.connect(port, "/jobs/" + jobId + "/events", alice)) {
      Event snapshot = stream.next();
      assertThat(snapshot.name()).isEqualTo("snapshot");
      assertThat(snapshot.json(json).at("/job/status").asString()).isEqualTo("FAILED");
      Event finished = stream.next();
      assertThat(finished.name()).isEqualTo("job.finished");
      assertThat(finished.json(json).get("status").asString()).isEqualTo("FAILED");
      assertThat(stream.awaitEnd()).isEmpty();
    }
  }

  @Test
  void aNewRequestForAStuckTopicRetriesItInsteadOfJoining() {
    stalled(props.maxAge().plusMinutes(1));
    String bob = TestJwts.valid("auth0|bob-" + UUID.randomUUID());

    JsonNode retry = api.body(api.postCourse(bob, UUID.randomUUID().toString(), topic));

    assertThat(retry.get("deduplicated").asBoolean()).isFalse();
    assertThat(retry.get("courseId").asString()).isEqualTo(courseId);
    assertThat(retry.get("jobId").asString()).isNotEqualTo(jobId);
    assertThat(stored("jobs", jobId)).isEqualTo("FAILED");
    assertThat(stored("courses", courseId)).isEqualTo("GENERATING");
    // Alice follows the new job too.
    assertThat(api.body(api.get("/courses/" + courseId, alice)).get("currentJobId").asString())
        .isEqualTo(retry.get("jobId").asString());
  }

  @Test
  void aJobPickedUpRecentlyIsNotTimedOutEvenIfCreatedLongerAgoThanTheMaxAge() {
    pickedUp();
    // Created long ago (e.g. it waited for the relay), but handed to Kafka just now.
    age(props.maxAge().multipliedBy(3));
    assertThat(progressedInTheLastMinute()).as("relay publish starts the clock").isTrue();

    assertThat(api.body(api.get("/jobs/" + jobId, alice)).get("status").asString())
        .isEqualTo("OUTLINING");
    assertThat(api.body(api.get("/courses/" + courseId, alice)).get("status").asString())
        .isEqualTo("GENERATING");
  }

  @Test
  void aJobStillQueuedCreatedLongerAgoThanTheMaxAgeIsTimedOutFromCreationAsBefore() {
    // The relay publishes at once here, so put the job back to how it is before relay publish:
    // a job whose course.requested has not been published yet (the outbox row stays published,
    // so the relay does not touch it again).
    pickedUp();
    jdbc.sql("UPDATE jobs SET status = 'QUEUED', last_progress_at = NULL WHERE id = :id")
        .param("id", UUID.fromString(jobId))
        .update();
    age(props.maxAge().plusMinutes(1));

    JsonNode job = api.body(api.get("/jobs/" + jobId, alice));

    assertThat(job.get("status").asString()).isEqualTo("FAILED");
    assertThat(job.get("error").asString()).isEqualTo("TIMED_OUT: no progress for PT1H");
    assertThat(stored("courses", courseId)).isEqualTo("FAILED");
  }

  /** Gets the job to GENERATING with the outline fixture (10 lessons); returns its lesson ids. */
  private List<UUID> generating() throws IOException {
    kafka.await(Topics.COURSE_REQUESTED, r -> courseId.equals(r.key()), 1, TIMEOUT);
    ObjectNode outlined = fixture("course.outlined");
    kafka.produce(Topics.COURSE_OUTLINED, courseId, json.writeValueAsString(outlined));
    Await.until("job GENERATING", () -> "GENERATING".equals(stored("jobs", jobId)));
    return jdbc.sql("SELECT id FROM lessons WHERE course_id = :c ORDER BY id")
        .param("c", UUID.fromString(courseId))
        .query(UUID.class)
        .list();
  }

  /** Sends one SUCCEEDED lesson.completed and waits until the API has counted it. */
  private void succeed(UUID lesson, int expectedDone) throws IOException {
    ObjectNode completed = fixture("lesson.completed");
    ((ObjectNode) completed.get("payload")).put("lessonId", lesson.toString());
    kafka.produce(Topics.LESSON_COMPLETED, courseId, json.writeValueAsString(completed));
    Await.until(
        expectedDone + " lessons counted",
        () ->
            jdbc.sql("SELECT done_lessons FROM jobs WHERE id = :id")
                    .param("id", UUID.fromString(jobId))
                    .query(Integer.class)
                    .single()
                == expectedDone);
  }

  private void lastProgress(Duration ago) {
    jdbc.sql(
            "UPDATE jobs SET last_progress_at = now() - make_interval(secs => :secs)"
                + " WHERE id = :id")
        .param("secs", ago.toSeconds())
        .param("id", UUID.fromString(jobId))
        .update();
  }

  @Test
  void aJobWithRecentResultsIsNotTimedOutEvenIfOlderThanTheMaxAge() throws IOException {
    List<UUID> lessons = generating();
    succeed(lessons.get(0), 1);
    succeed(lessons.get(1), 2);
    // Created long ago (e.g. it waited in a backlog), but its last result was just now.
    age(props.maxAge().multipliedBy(3));
    assertThat(progressedInTheLastMinute()).as("the counter update records progress").isTrue();

    JsonNode job = api.body(api.get("/jobs/" + jobId, alice));
    assertThat(job.get("status").asString()).isEqualTo("GENERATING");
    assertThat(job.get("doneLessons").asInt()).isEqualTo(2);
    assertThat(api.body(api.get("/courses/" + courseId, alice)).get("status").asString())
        .isEqualTo("GENERATING");
  }

  @Test
  void aJobWhoseLastResultIsOlderThanTheMaxAgeIsTimedOut() throws IOException {
    List<UUID> lessons = generating();
    succeed(lessons.get(0), 1);
    age(props.maxAge().multipliedBy(3));
    lastProgress(props.maxAge().plusMinutes(1));

    JsonNode job = api.body(api.get("/jobs/" + jobId, alice));

    assertThat(job.get("status").asString()).isEqualTo("FAILED");
    assertThat(job.get("error").asString()).isEqualTo("TIMED_OUT: no progress for PT1H");
    assertThat(job.get("doneLessons").asInt()).isEqualTo(1);
    assertThat(stored("courses", courseId)).isEqualTo("FAILED");
  }

  @Test
  void aLateLessonResultDoesNotReopenAnExpiredJob() throws IOException {
    generating();
    stalled(props.maxAge().plusMinutes(1));
    assertThat(api.body(api.get("/jobs/" + jobId, alice)).get("status").asString())
        .isEqualTo("FAILED");

    UUID lesson =
        jdbc.sql("SELECT id FROM lessons WHERE course_id = :c LIMIT 1")
            .param("c", UUID.fromString(courseId))
            .query(UUID.class)
            .single();
    ObjectNode completed = fixture("lesson.completed");
    ((ObjectNode) completed.get("payload")).put("lessonId", lesson.toString());
    RecordMetadata sent =
        kafka.produce(Topics.LESSON_COMPLETED, courseId, json.writeValueAsString(completed));
    kafka.awaitCommitted("ttl-api", sent, TIMEOUT);

    JsonNode job = api.body(api.get("/jobs/" + jobId, alice));
    assertThat(job.get("status").asString()).isEqualTo("FAILED");
    assertThat(job.get("doneLessons").asInt()).isZero();
    assertThat(stored("courses", courseId)).isEqualTo("FAILED");
  }

  private ObjectNode fixture(String type) throws IOException {
    ObjectNode event =
        (ObjectNode)
            json.readTree(
                Files.readString(
                    Path.of(System.getProperty("contracts.dir"))
                        .resolve("examples/events/" + type + ".valid.json")));
    event.put("eventId", UUID.randomUUID().toString());
    event.put("jobId", jobId);
    event.put("courseId", courseId);
    return event;
  }
}
