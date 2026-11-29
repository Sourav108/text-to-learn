package io.github.sourav108.texttolearn.job;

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

  /** QUEUED or GENERATING → FAILED. */
  public boolean fail(UUID jobId, String error) {
    String message =
        error.length() <= MAX_ERROR_LENGTH ? error : error.substring(0, MAX_ERROR_LENGTH);
    return jdbc.sql(
                """
                UPDATE jobs SET status = 'FAILED', error = :error, finished_at = now()
                WHERE id = :id AND status IN ('QUEUED', 'GENERATING')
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
