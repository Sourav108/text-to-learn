package io.github.sourav108.texttolearn.lesson;

import java.time.OffsetDateTime;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import tools.jackson.databind.json.JsonMapper;

/** Read access to lessons. */
@Repository
public class LessonRepository {

  private final JdbcClient jdbc;
  private final JsonMapper json;

  public LessonRepository(JdbcClient jdbc, JsonMapper json) {
    this.jdbc = jdbc;
    this.json = json;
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
