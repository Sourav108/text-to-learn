package io.github.sourav108.texttolearn.lesson;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.json.JsonMapper;

/**
 * Lessons. Result transitions are conditional UPDATEs (QUEUED at the expected revision); false
 * means the result was a duplicate or stale and changed nothing.
 */
@Repository
public class LessonRepository {

  /** Version of contracts/llm/lesson-content that this API stores and serves. */
  public static final int CONTENT_SCHEMA_VERSION = 1;

  private static final int MAX_ERROR_LENGTH = 500;
  private static final TypeReference<List<String>> STRING_LIST = new TypeReference<>() {};

  private final JdbcClient jdbc;
  private final JsonMapper json;

  public LessonRepository(JdbcClient jdbc, JsonMapper json) {
    this.jdbc = jdbc;
    this.json = json;
  }

  /**
   * QUEUED → SUCCEEDED with its content, if the lesson belongs to {@code courseId} and is still at
   * {@code revision}.
   *
   * @return false for a duplicate or stale result
   */
  public boolean markSucceeded(
      UUID lessonId,
      UUID courseId,
      int revision,
      String contentJson,
      int contentSchemaVersion,
      LessonView.GeneratedBy generatedBy) {
    return jdbc.sql(
                """
                UPDATE lessons
                SET status = 'SUCCEEDED', content = CAST(:content AS jsonb),
                    content_schema_version = :csv, last_error = NULL, updated_at = now(),
                    generated_by_provider = :provider, generated_by_model = :model
                WHERE id = :id AND course_id = :course AND revision = :revision
                  AND status = 'QUEUED'
                """)
            .param("id", lessonId)
            .param("course", courseId)
            .param("revision", revision)
            .param("content", contentJson)
            .param("csv", contentSchemaVersion)
            .param("provider", generatedBy == null ? null : generatedBy.provider())
            .param("model", generatedBy == null ? null : generatedBy.model())
            .update()
        == 1;
  }

  /**
   * QUEUED → FAILED with the worker's error, under the same conditions as {@link #markSucceeded}.
   *
   * @return false for a duplicate or stale result
   */
  public boolean markFailed(UUID lessonId, UUID courseId, int revision, String error) {
    String message =
        error.length() <= MAX_ERROR_LENGTH ? error : error.substring(0, MAX_ERROR_LENGTH);
    return jdbc.sql(
                """
                UPDATE lessons SET status = 'FAILED', last_error = :error, updated_at = now()
                WHERE id = :id AND course_id = :course AND revision = :revision
                  AND status = 'QUEUED'
                """)
            .param("id", lessonId)
            .param("course", courseId)
            .param("revision", revision)
            .param("error", message)
            .update()
        == 1;
  }

  /**
   * A QUEUED lesson of a GENERATING course job that has had no result for longer than the sweeper's
   * timeout.
   */
  public record StaleLesson(UUID id, UUID courseId, UUID jobId, int revision, int attempts) {}

  /**
   * Locks up to {@code limit} lessons QUEUED for longer than {@code olderThan} (oldest first) whose
   * course has a GENERATING job, until the transaction ends. Rows another sweeper holds are
   * skipped. {@code queued_at} is when the lesson was last enqueued (fan-out or re-enqueue), not
   * when a worker picked it up: the API never learns that.
   */
  public List<StaleLesson> lockStaleQueued(Duration olderThan, int limit) {
    return jdbc.sql(
            """
            SELECT l.id, l.course_id, j.id AS job_id, l.revision, l.attempts
            FROM lessons l
            JOIN jobs j ON j.course_id = l.course_id AND j.kind = 'COURSE'
                       AND j.status = 'GENERATING'
            WHERE l.status = 'QUEUED'
              AND l.queued_at < now() - make_interval(secs => :seconds)
            ORDER BY l.queued_at
            LIMIT :limit
            FOR UPDATE OF l SKIP LOCKED
            """)
        .param("seconds", olderThan.toMillis() / 1000.0)
        .param("limit", limit)
        .query(StaleLesson.class)
        .list();
  }

  /**
   * One more delivery of a QUEUED lesson: {@code attempts + 1}, and {@code queued_at} restarts the
   * sweeper's clock. Conditional on QUEUED at {@code revision} and on {@code attempts <
   * maxAttempts}, so no caller (sweeper or replay) can deliver a lesson more than {@code
   * maxAttempts} times.
   *
   * @return the new attempt count, or empty if the lesson has moved on or used its attempts
   */
  public Optional<Integer> requeue(UUID lessonId, int revision, int maxAttempts) {
    return jdbc.sql(
            """
            UPDATE lessons SET attempts = attempts + 1, queued_at = now(), updated_at = now()
            WHERE id = :id AND revision = :revision AND status = 'QUEUED'
              AND attempts < :max
            RETURNING attempts
            """)
        .param("id", lessonId)
        .param("revision", revision)
        .param("max", maxAttempts)
        .query(Integer.class)
        .optional();
  }

  /** The {@code lesson.requested} payload for the lesson's current revision. */
  public Optional<LessonTasks.Task> task(UUID lessonId) {
    return jdbc.sql(
            """
            SELECT l.id, l.revision, l.title, c.title AS course_title, c.prompt_version,
                   m.title AS module_title, m.objectives::text AS objectives,
                   ARRAY(SELECT s.title FROM lessons s
                         WHERE s.module_id = l.module_id AND s.id <> l.id
                         ORDER BY s.position) AS siblings
            FROM lessons l
            JOIN modules m ON m.id = l.module_id
            JOIN courses c ON c.id = l.course_id
            WHERE l.id = :id
            """)
        .param("id", lessonId)
        .query((rs, i) ->
            new LessonTasks.Task(
                rs.getObject("id", UUID.class),
                rs.getInt("revision"),
                rs.getString("course_title"),
                rs.getInt("prompt_version"),
                rs.getString("module_title"),
                json.readValue(rs.getString("objectives"), STRING_LIST),
                rs.getString("title"),
                List.of((String[]) rs.getArray("siblings").getArray())))
        .optional();
  }

  /** A lesson's status and revision, and the course it belongs to. */
  public record State(UUID courseId, String status, int revision, int attempts) {}

  public Optional<State> state(UUID lessonId) {
    return jdbc.sql("SELECT course_id, status, revision, attempts FROM lessons WHERE id = :id")
        .param("id", lessonId)
        .query(State.class)
        .optional();
  }

  /** The lesson if the user is enrolled in its course; empty otherwise (no existence leak). */
  public Optional<LessonView> findForUser(UUID lessonId, UUID userId) {
    return jdbc.sql(
            """
            SELECT l.id, l.course_id, l.module_id, m.position AS module_position, l.position,
                   l.title, l.status, l.content_schema_version, l.content::text AS content,
                   l.generated_by_provider, l.generated_by_model, l.updated_at
            FROM lessons l
            JOIN modules m ON m.id = l.module_id
            JOIN enrollments e ON e.course_id = l.course_id AND e.user_id = :user
            WHERE l.id = :id
            """)
        .param("id", lessonId)
        .param("user", userId)
        .query((rs, i) -> {
          String content = rs.getString("content");
          String provider = rs.getString("generated_by_provider");
          return new LessonView(
              rs.getObject("id", UUID.class),
              rs.getObject("course_id", UUID.class),
              rs.getObject("module_id", UUID.class),
              rs.getInt("module_position"),
              rs.getInt("position"),
              rs.getString("title"),
              rs.getString("status"),
              rs.getObject("content_schema_version", Integer.class),
              content == null ? null : json.readTree(content),
              provider == null
                  ? null
                  : new LessonView.GeneratedBy(provider, rs.getString("generated_by_model")),
              rs.getObject("updated_at", OffsetDateTime.class));
        })
        .optional();
  }
}
