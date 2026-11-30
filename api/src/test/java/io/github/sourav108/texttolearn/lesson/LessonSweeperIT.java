package io.github.sourav108.texttolearn.lesson;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sourav108.texttolearn.event.Topics;
import io.github.sourav108.texttolearn.support.Api;
import io.github.sourav108.texttolearn.support.GeneratingCourse;
import io.github.sourav108.texttolearn.support.IntegrationTest;
import io.github.sourav108.texttolearn.support.KafkaTestClient;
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

/**
 * The stuck-lesson sweeper. Each test starts a course with 10 QUEUED lessons (the test plays the
 * worker), ages some of them past the 10-minute timeout, and runs one sweep. The scheduled sweeper
 * is parked for tests (see IntegrationTest); the database is shared, so assertions are about this
 * test's lessons only.
 */
@IntegrationTest
class LessonSweeperIT {

  private static final Duration TIMEOUT = Duration.ofSeconds(20);
  private static final String API_GROUP = "ttl-api";

  @Value("${local.server.port}")
  private int port;

  @Autowired private JsonMapper json;
  @Autowired private JdbcClient jdbc;
  @Autowired private KafkaTestClient kafka;
  @Autowired private LessonSweeper sweeper;
  @Autowired private SweeperProperties props;

  private GeneratingCourse course;

  @BeforeEach
  void startGenerating() {
    course = GeneratingCourse.start(new Api(port, json), json, kafka, jdbc);
  }

  /** Makes the lesson look enqueued 11 minutes ago, with {@code attempts} deliveries so far. */
  private void age(UUID lesson, int attempts) {
    jdbc.sql(
            """
            UPDATE lessons SET queued_at = now() - interval '11 minutes', attempts = :attempts
            WHERE id = :id
            """)
        .param("id", lesson)
        .param("attempts", attempts)
        .update();
  }

  private String lesson(UUID id) {
    return jdbc.sql("SELECT status || ':' || attempts FROM lessons WHERE id = :id")
        .param("id", id)
        .query(String.class)
        .single();
  }

  private boolean queuedRecently(UUID id) {
    return jdbc.sql("SELECT queued_at > now() - interval '1 minute' FROM lessons WHERE id = :id")
        .param("id", id)
        .query(Boolean.class)
        .single();
  }

  private String job() {
    return jdbc.sql(
            "SELECT status || ':' || done_lessons || ':' || failed_lessons FROM jobs WHERE id = :id")
        .param("id", course.jobId())
        .query(String.class)
        .single();
  }

  private String courseStatus() {
    return jdbc.sql("SELECT status FROM courses WHERE id = :id")
        .param("id", course.courseId())
        .query(String.class)
        .single();
  }

  private List<ConsumerRecord<String, String>> requested(UUID lesson, int attempt, int count) {
    return kafka.await(
        Topics.LESSON_REQUESTED,
        r ->
            lesson.toString().equals(r.key())
                && json.readTree(r.value()).path("attempt").asInt() == attempt,
        count,
        TIMEOUT);
  }

  @Test
  void defaultsMatchThePlan() {
    assertThat(props.queuedTimeout()).isEqualTo(Duration.ofMinutes(10));
    assertThat(props.maxAttempts()).isEqualTo(3);
    assertThat(props.interval()).isEqualTo(Duration.ofHours(1)); // parked for tests
  }

  @Test
  void aStaleLessonBelowMaxAttemptsIsReEnqueuedWithTheNextAttempt() {
    UUID stale = course.lessons().getFirst();
    UUID fresh = course.lessons().get(1);
    age(stale, 1);

    sweeper.sweep();

    assertThat(lesson(stale)).isEqualTo("QUEUED:2");
    assertThat(queuedRecently(stale)).as("the clock restarts").isTrue();
    assertThat(lesson(fresh)).as("not stale: untouched").isEqualTo("QUEUED:1");
    ConsumerRecord<String, String> task = requested(stale, 2, 1).getFirst();
    JsonNode event = json.readTree(task.value());
    assertThat(event.get("jobId").asString()).isEqualTo(course.jobId().toString());
    assertThat(event.at("/payload/lessonId").asString()).isEqualTo(stale.toString());
    assertThat(event.at("/payload/revision").asInt()).isZero();
    assertThat(event.at("/payload/lessonTitle").asString()).isNotBlank();
    assertThat(event.at("/payload/siblingLessonTitles").size()).isPositive();
    assertThat(job()).isEqualTo("GENERATING:0:0");

    // Swept again at once: no longer stale, nothing happens.
    sweeper.sweep();
    assertThat(lesson(stale)).isEqualTo("QUEUED:2");
  }

  @Test
  void aStaleLessonAtMaxAttemptsFailsAndIsCountedLikeAWorkerFailure() {
    UUID stuck = course.lessons().get(4);
    for (UUID l : course.lessons()) {
      if (!l.equals(stuck)) {
        RecordMetadata sent =
            kafka.produce(
                Topics.LESSON_COMPLETED,
                course.courseId().toString(),
                json.writeValueAsString(course.succeeded(json, l)));
        kafka.awaitCommitted(API_GROUP, sent, TIMEOUT);
      }
    }
    assertThat(job()).isEqualTo("GENERATING:9:0");
    age(stuck, props.maxAttempts());

    sweeper.sweep();

    assertThat(lesson(stuck)).isEqualTo("FAILED:3");
    assertThat(
            jdbc.sql("SELECT last_error FROM lessons WHERE id = :id")
                .param("id", stuck)
                .query(String.class)
                .single())
        .startsWith("TIMED_OUT: no result within PT10M after 3 deliveries");
    assertThat(job()).isEqualTo("PARTIAL:9:1");
    assertThat(courseStatus()).isEqualTo("PARTIAL");
  }

  @Test
  void everyLessonStuckAtMaxAttemptsFailsTheJobAndCourse() {
    course.lessons().forEach(l -> age(l, 3));

    sweeper.sweep();

    course.lessons().forEach(l -> assertThat(lesson(l)).isEqualTo("FAILED:3"));
    assertThat(job()).isEqualTo("FAILED:0:10");
    assertThat(courseStatus()).isEqualTo("FAILED");
  }

  /** The bound: three sweeps of a lesson that never gets a result end it, whatever happens. */
  @Test
  void aLessonThatNeverGetsAResultIsFailedAfterMaxAttemptsDeliveries() {
    UUID lesson = course.lessons().get(2);
    for (int attempt = 1; attempt <= props.maxAttempts(); attempt++) {
      assertThat(lesson(lesson)).isEqualTo("QUEUED:" + attempt);
      age(lesson, attempt);
      sweeper.sweep();
    }
    assertThat(lesson(lesson)).isEqualTo("FAILED:3");
    assertThat(job()).isEqualTo("GENERATING:0:1");
  }

  @Test
  void aLateResultForAReEnqueuedLessonIsAcceptedOnceAndTheOtherDeliveryIsIgnored() {
    UUID lesson = course.lessons().get(5);
    age(lesson, 1);
    sweeper.sweep();
    assertThat(lesson(lesson)).isEqualTo("QUEUED:2");

    // The first delivery's result arrives late, then the second delivery's.
    for (int i = 0; i < 2; i++) {
      RecordMetadata sent =
          kafka.produce(
              Topics.LESSON_COMPLETED,
              course.courseId().toString(),
              json.writeValueAsString(course.succeeded(json, lesson)));
      kafka.awaitCommitted(API_GROUP, sent, TIMEOUT);
    }
    assertThat(lesson(lesson)).isEqualTo("SUCCEEDED:2");
    assertThat(job()).isEqualTo("GENERATING:1:0");
  }

  @Test
  void lessonsOfAJobThatIsNoLongerGeneratingAreLeftAlone() {
    jdbc.sql("UPDATE jobs SET status = 'FAILED', finished_at = now() WHERE id = :id")
        .param("id", course.jobId())
        .update();
    UUID lesson = course.lessons().getFirst();
    age(lesson, 1);

    sweeper.sweep();

    assertThat(lesson(lesson)).isEqualTo("QUEUED:1");
  }
}
