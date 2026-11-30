package io.github.sourav108.texttolearn.course;

import io.github.sourav108.texttolearn.common.UuidV7;
import io.github.sourav108.texttolearn.youtube.Video;
import io.github.sourav108.texttolearn.youtube.VideoQueries;
import io.github.sourav108.texttolearn.youtube.VideoService;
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

  private static final TypeReference<List<String>> STRING_LIST = new TypeReference<>() {};

  /** Identity and status of a course found by its dedupe key. */
  public record CourseRef(UUID id, String status) {}

  private final JdbcClient jdbc;
  private final JsonMapper json;
  private final VideoService videos;

  public CourseRepository(JdbcClient jdbc, JsonMapper json, VideoService videos) {
    this.jdbc = jdbc;
    this.json = json;
    this.videos = videos;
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
    finish(courseId, "FAILED");
  }

  /**
   * GENERATING → {@code status} (READY, PARTIAL or FAILED) when its job finishes. A course that
   * already left GENERATING is left alone.
   */
  public void finish(UUID courseId, String status) {
    jdbc.sql(
            """
            UPDATE courses SET status = :status, updated_at = now()
            WHERE id = :id AND status = 'GENERATING'
            """)
        .param("id", courseId)
        .param("status", status)
        .update();
  }

  /** Most courses {@code GET /courses} returns; the newest enrollments first. */
  static final int MAX_LISTED = 200;

  /** The courses the user is enrolled in, most recently enrolled first. */
  public List<CourseSummary> listForUser(UUID userId) {
    return jdbc.sql(
            """
            SELECT c.id, e.via_job_id AS current_job_id, c.topic_display AS topic, c.title,
                   c.status,
                   count(l.id)::int AS total_lessons,
                   (count(l.id) FILTER (WHERE l.status = 'SUCCEEDED'))::int AS succeeded_lessons,
                   (count(l.id) FILTER (WHERE l.status = 'FAILED'))::int AS failed_lessons,
                   e.enrolled_at
            FROM enrollments e
            JOIN courses c ON c.id = e.course_id
            LEFT JOIN lessons l ON l.course_id = c.id
            WHERE e.user_id = :user
            GROUP BY c.id, e.via_job_id, e.enrolled_at
            ORDER BY e.enrolled_at DESC, c.id
            LIMIT :max
            """)
        .param("user", userId)
        .param("max", MAX_LISTED)
        .query(CourseSummary.class)
        .list();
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
              String query = rs.getString("video_query");
              return new CourseView.ModuleView(
                  moduleId,
                  rs.getInt("position"),
                  rs.getString("title"),
                  json.readValue(rs.getString("objectives"), STRING_LIST),
                  query,
                  List.of(),
                  query == null ? null : VideoQueries.searchUrl(query),
                  lessonsByModule.getOrDefault(moduleId, List.of()));
            })
            .list();
    Map<String, List<Video>> cached =
        videos.cached(modules.stream().map(CourseView.ModuleView::videoQuery).toList());
    // A lookup lost to a restart (it is fire-and-forget) catches up when the course is read.
    if (modules.stream()
        .anyMatch(m ->
            m.videoQuery() != null
                && !cached.containsKey(VideoQueries.normalize(m.videoQuery())))) {
      videos.resolveLater(courseId);
    }
    modules =
        modules.stream()
            .map(m ->
                m.videoQuery() == null
                    ? m
                    : new CourseView.ModuleView(
                        m.id(),
                        m.position(),
                        m.title(),
                        m.objectives(),
                        m.videoQuery(),
                        cached.getOrDefault(VideoQueries.normalize(m.videoQuery()), List.of()),
                        m.videoSearchUrl(),
                        m.lessons()))
            .toList();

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
