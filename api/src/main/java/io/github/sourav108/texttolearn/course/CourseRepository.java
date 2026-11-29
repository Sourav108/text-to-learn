package io.github.sourav108.texttolearn.course;

import io.github.sourav108.texttolearn.common.UuidV7;
import io.github.sourav108.texttolearn.generation.GeneratedCourse;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Shared courses with their modules and lessons. */
@Repository
public class CourseRepository {

  /** Content schema version of lesson JSON produced from contracts/llm/lesson-content. */
  public static final int CONTENT_SCHEMA_VERSION = 1;

  private static final TypeReference<List<String>> STRING_LIST = new TypeReference<>() {};

  /** Identity and status of a course found by its dedupe key. */
  public record CourseRef(UUID id, String status) {}

  private final JdbcClient jdbc;
  private final JsonMapper json;

  public CourseRepository(JdbcClient jdbc, JsonMapper json) {
    this.jdbc = jdbc;
    this.json = json;
  }

  /**
   * Inserts a GENERATING course unless one with the same (topic_hash, prompt_version) exists.
   * Concurrent callers block on the unique index until the first commits, so exactly one wins.
   *
   * @return true if this call created the course
   */
  public boolean insertIfAbsent(UUID id, NormalizedTopic topic, int promptVersion, UUID createdBy) {
    return jdbc.sql(
                """
                INSERT INTO courses
                    (id, topic_display, topic_norm, topic_hash, prompt_version, status, created_by)
                VALUES (:id, :display, :norm, :hash, :pv, 'GENERATING', :createdBy)
                ON CONFLICT (topic_hash, prompt_version) DO NOTHING
                """)
            .param("id", id)
            .param("display", topic.display())
            .param("norm", topic.norm())
            .param("hash", topic.hash())
            .param("pv", promptVersion)
            .param("createdBy", createdBy)
            .update()
        == 1;
  }

  /** Locks the course row for the rest of the transaction. */
  public CourseRef lockByTopic(byte[] topicHash, int promptVersion) {
    return jdbc.sql(
            """
            SELECT id, status FROM courses
            WHERE topic_hash = :hash AND prompt_version = :pv
            FOR UPDATE
            """)
        .param("hash", topicHash)
        .param("pv", promptVersion)
        .query(CourseRef.class)
        .single();
  }

  /** FAILED → GENERATING, so a new request can retry generation. */
  public boolean resetFailed(UUID courseId) {
    return jdbc.sql(
                """
                UPDATE courses SET status = 'GENERATING', updated_at = now()
                WHERE id = :id AND status = 'FAILED'
                """)
            .param("id", courseId)
            .update()
        == 1;
  }

  /** Stores the generated outline and lessons and marks the course READY. */
  public void saveGenerated(UUID courseId, GeneratedCourse course) {
    jdbc.sql("DELETE FROM modules WHERE course_id = :id").param("id", courseId).update();
    int modulePosition = 0;
    for (GeneratedCourse.Module module : course.modules()) {
      UUID moduleId = UuidV7.next();
      jdbc.sql(
              """
              INSERT INTO modules (id, course_id, position, title, objectives, video_query)
              VALUES (:id, :course, :position, :title, CAST(:objectives AS jsonb), :videoQuery)
              """)
          .param("id", moduleId)
          .param("course", courseId)
          .param("position", ++modulePosition)
          .param("title", module.title())
          .param("objectives", json.writeValueAsString(module.objectives()))
          .param("videoQuery", module.videoQuery())
          .update();
      int lessonPosition = 0;
      for (GeneratedCourse.Lesson lesson : module.lessons()) {
        jdbc.sql(
                """
                INSERT INTO lessons (id, module_id, course_id, position, title, status,
                                     content, content_schema_version)
                VALUES (:id, :module, :course, :position, :title, 'SUCCEEDED',
                        CAST(:content AS jsonb), :csv)
                """)
            .param("id", UuidV7.next())
            .param("module", moduleId)
            .param("course", courseId)
            .param("position", ++lessonPosition)
            .param("title", lesson.title())
            .param("content", json.writeValueAsString(lesson.content()))
            .param("csv", CONTENT_SCHEMA_VERSION)
            .update();
      }
    }
    int updated =
        jdbc.sql(
                """
                UPDATE courses
                SET title = :title, description = :description, status = 'READY',
                    updated_at = now()
                WHERE id = :id AND status = 'GENERATING'
                """)
            .param("id", courseId)
            .param("title", course.title())
            .param("description", course.description())
            .update();
    if (updated != 1) {
      throw new IllegalStateException("course " + courseId + " is no longer GENERATING");
    }
  }

  /** A lesson created from an outline, with what its {@code lesson.requested} needs. */
  public record QueuedLesson(
      UUID id,
      String moduleTitle,
      List<String> moduleObjectives,
      String title,
      List<String> siblingTitles) {

    public QueuedLesson {
      moduleObjectives = List.copyOf(moduleObjectives);
      siblingTitles = List.copyOf(siblingTitles);
    }
  }

  /** The course's title and prompt version after its outline was stored. */
  public record OutlinedCourse(String title, int promptVersion, List<QueuedLesson> lessons) {
    public OutlinedCourse {
      lessons = List.copyOf(lessons);
    }
  }

  /**
   * Stores a validated outline (contracts/llm/course-outline) for a GENERATING course: its title
   * and description, and its modules and lessons, with every lesson QUEUED (attempt 1). Positions
   * are array order, 1-based. Modules left from an earlier attempt are replaced.
   *
   * @throws IllegalStateException if the course is not GENERATING
   */
  public OutlinedCourse saveOutline(UUID courseId, JsonNode outline) {
    Integer promptVersion =
        jdbc.sql(
                """
                UPDATE courses
                SET title = :title, description = :description, updated_at = now()
                WHERE id = :id AND status = 'GENERATING'
                RETURNING prompt_version
                """)
            .param("id", courseId)
            .param("title", outline.path("title").asString())
            .param("description", outline.path("description").asString())
            .query(Integer.class)
            .optional()
            .orElseThrow(
                () -> new IllegalStateException("course " + courseId + " is not GENERATING"));

    jdbc.sql("DELETE FROM modules WHERE course_id = :id").param("id", courseId).update();
    List<QueuedLesson> queued = new ArrayList<>();
    int modulePosition = 0;
    for (JsonNode module : outline.path("modules")) {
      UUID moduleId = UuidV7.next();
      List<String> objectives = json.treeToValue(module.path("objectives"), STRING_LIST);
      String moduleTitle = module.path("title").asString();
      jdbc.sql(
              """
              INSERT INTO modules (id, course_id, position, title, objectives, video_query)
              VALUES (:id, :course, :position, :title, CAST(:objectives AS jsonb), :videoQuery)
              """)
          .param("id", moduleId)
          .param("course", courseId)
          .param("position", ++modulePosition)
          .param("title", moduleTitle)
          .param("objectives", json.writeValueAsString(objectives))
          .param("videoQuery", module.path("videoQuery").asString())
          .update();

      List<String> titles = new ArrayList<>();
      module.path("lessons").forEach(l -> titles.add(l.path("title").asString()));
      for (int l = 0; l < titles.size(); l++) {
        UUID lessonId = UuidV7.next();
        jdbc.sql(
                """
                INSERT INTO lessons (id, module_id, course_id, position, title, status,
                                     attempts, queued_at)
                VALUES (:id, :module, :course, :position, :title, 'QUEUED', 1, now())
                """)
            .param("id", lessonId)
            .param("module", moduleId)
            .param("course", courseId)
            .param("position", l + 1)
            .param("title", titles.get(l))
            .update();
        List<String> siblings = new ArrayList<>(titles);
        siblings.remove(l);
        queued.add(new QueuedLesson(lessonId, moduleTitle, objectives, titles.get(l), siblings));
      }
    }
    return new OutlinedCourse(outline.path("title").asString(), promptVersion, queued);
  }

  public void markFailed(UUID courseId) {
    jdbc.sql(
            """
            UPDATE courses SET status = 'FAILED', updated_at = now()
            WHERE id = :id AND status = 'GENERATING'
            """)
        .param("id", courseId)
        .update();
  }

  /** The course if the user is enrolled in it; empty otherwise (no existence leak). */
  public Optional<CourseView> findForUser(UUID courseId, UUID userId) {
    record Header(
        UUID id,
        UUID viaJobId,
        String topicDisplay,
        String title,
        String description,
        String status,
        int promptVersion,
        OffsetDateTime createdAt) {}

    Optional<Header> header =
        jdbc.sql(
                """
                SELECT c.id, e.via_job_id, c.topic_display, c.title, c.description, c.status,
                       c.prompt_version, c.created_at
                FROM courses c
                JOIN enrollments e ON e.course_id = c.id AND e.user_id = :user
                WHERE c.id = :id
                """)
            .param("id", courseId)
            .param("user", userId)
            .query(Header.class)
            .optional();
    if (header.isEmpty()) {
      return Optional.empty();
    }

    Map<UUID, List<CourseView.LessonSummary>> lessonsByModule = new LinkedHashMap<>();
    jdbc.sql(
            """
            SELECT id, module_id, position, title, status FROM lessons
            WHERE course_id = :id ORDER BY position
            """)
        .param("id", courseId)
        .query(rs -> {
          lessonsByModule
              .computeIfAbsent(rs.getObject("module_id", UUID.class), k -> new ArrayList<>())
              .add(
                  new CourseView.LessonSummary(
                      rs.getObject("id", UUID.class),
                      rs.getInt("position"),
                      rs.getString("title"),
                      rs.getString("status")));
        });

    List<CourseView.ModuleView> modules =
        jdbc.sql(
                """
                SELECT id, position, title, objectives::text AS objectives, video_query
                FROM modules WHERE course_id = :id ORDER BY position
                """)
            .param("id", courseId)
            .query((rs, i) -> {
              UUID moduleId = rs.getObject("id", UUID.class);
              return new CourseView.ModuleView(
                  moduleId,
                  rs.getInt("position"),
                  rs.getString("title"),
                  json.readValue(rs.getString("objectives"), STRING_LIST),
                  rs.getString("video_query"),
                  lessonsByModule.getOrDefault(moduleId, List.of()));
            })
            .list();

    Header h = header.get();
    return Optional.of(
        new CourseView(
            h.id(),
            h.viaJobId(),
            h.topicDisplay(),
            h.title(),
            h.description(),
            h.status(),
            h.promptVersion(),
            h.createdAt(),
            modules));
  }
}
