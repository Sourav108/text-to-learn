package io.github.sourav108.texttolearn.support;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sourav108.texttolearn.event.Topics;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * A course whose job is GENERATING with the outline fixture's 10 lessons QUEUED, for tests that
 * play the worker by hand: POST /courses, wait for course.requested, produce course.outlined.
 */
public record GeneratingCourse(String token, UUID jobId, UUID courseId, List<UUID> lessons) {

  public static final int LESSONS = 10;
  private static final Duration TIMEOUT = Duration.ofSeconds(20);

  public static GeneratingCourse start(
      Api api, JsonMapper json, KafkaTestClient kafka, JdbcClient jdbc) {
    String token = TestJwts.valid("auth0|user-" + UUID.randomUUID());
    JsonNode body =
        api.body(
            api.postCourse(token, UUID.randomUUID().toString(), "Course " + UUID.randomUUID()));
    UUID jobId = UUID.fromString(body.get("jobId").asString());
    UUID courseId = UUID.fromString(body.get("courseId").asString());
    kafka.await(
        Topics.COURSE_REQUESTED,
        rec -> courseId.toString().equals(rec.key()) && rec.value().contains(jobId.toString()),
        1,
        TIMEOUT);
    ObjectNode outlined = fixture(json, "course.outlined", jobId, courseId);
    kafka.produce(Topics.COURSE_OUTLINED, courseId.toString(), json.writeValueAsString(outlined));
    Await.until(
        "job GENERATING",
        () ->
            "GENERATING"
                .equals(
                    jdbc.sql("SELECT status FROM jobs WHERE id = :id")
                        .param("id", jobId)
                        .query(String.class)
                        .single()));
    List<UUID> lessons =
        jdbc.sql(
                """
                SELECT l.id FROM lessons l JOIN modules m ON m.id = l.module_id
                WHERE l.course_id = :c ORDER BY m.position, l.position
                """)
            .param("c", courseId)
            .query(UUID.class)
            .list();
    assertThat(lessons).hasSize(LESSONS);
    return new GeneratingCourse(token, jobId, courseId, lessons);
  }

  /** An event fixture (contracts/examples/events) with a fresh eventId and this job's ids. */
  public static ObjectNode fixture(JsonMapper json, String type, UUID jobId, UUID courseId) {
    try {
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
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  public ObjectNode fixture(JsonMapper json, String type) {
    return fixture(json, type, jobId, courseId);
  }

  /** A SUCCEEDED lesson.completed for {@code lessonId} (revision 0). */
  public ObjectNode succeeded(JsonMapper json, UUID lessonId) {
    ObjectNode event = fixture(json, "lesson.completed");
    ((ObjectNode) event.get("payload")).put("lessonId", lessonId.toString());
    return event;
  }

  /** A lesson.requested for {@code lessonId} at revision 0, attempt 1. */
  public ObjectNode requested(JsonMapper json, UUID lessonId) {
    ObjectNode event = fixture(json, "lesson.requested");
    ((ObjectNode) event.get("payload")).put("lessonId", lessonId.toString());
    return event;
  }
}
