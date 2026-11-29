package io.github.sourav108.texttolearn.job;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/**
 * Generation jobs. Every status change is a conditional UPDATE on the expected current status;
 * false means the transition was not applied (duplicate or out-of-order).
 */
@Repository
public class JobRepository {

  private static final int MAX_ERROR_LENGTH = 500;

  private final JdbcClient jdbc;

  public JobRepository(JdbcClient jdbc) {
    this.jdbc = jdbc;
  }

  public void insertCourseJob(UUID jobId, UUID requestedBy, UUID courseId) {
    jdbc.sql(
            """
            INSERT INTO jobs (id, requested_by, course_id, kind, status)
            VALUES (:id, :user, :course, 'COURSE', 'QUEUED')
            """)
        .param("id", jobId)
        .param("user", requestedBy)
        .param("course", courseId)
        .update();
  }

  /** The newest COURSE job for a course: what a deduplicated request follows. */
  public UUID latestCourseJob(UUID courseId) {
    return jdbc.sql(
            """
            SELECT id FROM jobs WHERE course_id = :course AND kind = 'COURSE'
            ORDER BY created_at DESC, id DESC LIMIT 1
            """)
        .param("course", courseId)
        .query(UUID.class)
        .single();
  }

  /** QUEUED → GENERATING. */
  public boolean start(UUID jobId) {
    return jdbc.sql(
                """
                UPDATE jobs SET status = 'GENERATING', started_at = now()
                WHERE id = :id AND status = 'QUEUED'
                """)
            .param("id", jobId)
            .update()
        == 1;
  }

  /**
   * QUEUED → OUTLINING for jobs whose {@code course.requested} the relay just published. Jobs that
   * have already moved on are left alone.
   */
  public int markOutlining(List<UUID> jobIds) {
    if (jobIds.isEmpty()) {
      return 0;
    }
    return jdbc.sql(
            """
            UPDATE jobs SET status = 'OUTLINING', started_at = COALESCE(started_at, now())
            WHERE id IN (:ids) AND status = 'QUEUED'
            """)
        .param("ids", jobIds)
        .update();
  }

  /**
   * QUEUED or OUTLINING → GENERATING when the outline of this course's job arrives, with the number
   * of lessons it fans out. QUEUED is accepted because the outline can arrive before the relay's
   * transaction marking OUTLINING commits.
   *
   * @return false for a duplicate or stale event (job already past outlining, or not this course's)
   */
  public boolean startGenerating(UUID jobId, UUID courseId, int totalLessons) {
    return jdbc.sql(
                """
                UPDATE jobs SET status = 'GENERATING', total_lessons = :total,
                                started_at = COALESCE(started_at, now())
                WHERE id = :id AND course_id = :course AND kind = 'COURSE'
                  AND status IN ('QUEUED', 'OUTLINING')
                """)
            .param("id", jobId)
            .param("course", courseId)
            .param("total", totalLessons)
            .update()
        == 1;
  }

  /**
   * QUEUED or OUTLINING → FAILED when this course's outline step failed.
   *
   * @return false for a duplicate or stale event
   */
  public boolean failOutline(UUID jobId, UUID courseId, String error) {
    return jdbc.sql(
                """
                UPDATE jobs SET status = 'FAILED', error = :error, finished_at = now()
                WHERE id = :id AND course_id = :course AND kind = 'COURSE'
                  AND status IN ('QUEUED', 'OUTLINING')
                """)
            .param("id", jobId)
            .param("course", courseId)
            .param("error", truncate(error))
            .update()
        == 1;
  }

  private static String truncate(String error) {
    return error.length() <= MAX_ERROR_LENGTH ? error : error.substring(0, MAX_ERROR_LENGTH);
  }

  /** GENERATING → COMPLETED, with every lesson done. */
  public boolean complete(UUID jobId, int lessons) {
    return jdbc.sql(
                """
                UPDATE jobs SET status = 'COMPLETED', total_lessons = :n, done_lessons = :n,
                                finished_at = now()
                WHERE id = :id AND status = 'GENERATING'
                """)
            .param("id", jobId)
            .param("n", lessons)
            .update()
        == 1;
  }

  /** QUEUED, OUTLINING or GENERATING → FAILED. */
  public boolean fail(UUID jobId, String error) {
    String message = truncate(error);
    return jdbc.sql(
                """
                UPDATE jobs SET status = 'FAILED', error = :error, finished_at = now()
                WHERE id = :id AND status IN ('QUEUED', 'OUTLINING', 'GENERATING')
                """)
            .param("id", jobId)
            .param("error", message)
            .update()
        == 1;
  }

  /** The job if the user requested it or is enrolled in its course. */
  public Optional<JobView> findVisible(UUID jobId, UUID userId) {
    return jdbc.sql(
            """
            SELECT j.id, j.kind, j.status, j.course_id, j.total_lessons, j.done_lessons,
                   j.failed_lessons, j.error, j.created_at, j.started_at, j.finished_at
            FROM jobs j
            WHERE j.id = :id
              AND (j.requested_by = :user
                   OR EXISTS (SELECT 1 FROM enrollments e
                              WHERE e.course_id = j.course_id AND e.user_id = :user))
            """)
        .param("id", jobId)
        .param("user", userId)
        .query(JobView.class)
        .optional();
  }
}
