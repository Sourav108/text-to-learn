package io.github.sourav108.texttolearn.lesson;

import java.time.OffsetDateTime;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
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
      UUID lessonId, UUID courseId, int revision, String contentJson, int contentSchemaVersion) {
    return jdbc.sql(
                """
                UPDATE lessons
                SET status = 'SUCCEEDED', content = CAST(:content AS jsonb),
                    content_schema_version = :csv, last_error = NULL, updated_at = now()
                WHERE id = :id AND course_id = :course AND revision = :revision
                  AND status = 'QUEUED'
                """)
            .param("id", lessonId)
            .param("course", courseId)
            .param("revision", revision)
            .param("content", contentJson)
            .param("csv", contentSchemaVersion)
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

  /** The lesson if the user is enrolled in its course; empty otherwise (no existence leak). */
  public Optional<LessonView> findForUser(UUID lessonId, UUID userId) {
    return jdbc.sql(
            """
            SELECT l.id, l.course_id, l.module_id, m.position AS module_position, l.position,
                   l.title, l.status, l.content_schema_version, l.content::text AS content,
                   l.updated_at
            FROM lessons l
            JOIN modules m ON m.id = l.module_id
            JOIN enrollments e ON e.course_id = l.course_id AND e.user_id = :user
            WHERE l.id = :id
            """)
        .param("id", lessonId)
        .param("user", userId)
        .query((rs, i) -> {
          String content = rs.getString("content");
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
              rs.getObject("updated_at", OffsetDateTime.class));
        })
        .optional();
  }
}
