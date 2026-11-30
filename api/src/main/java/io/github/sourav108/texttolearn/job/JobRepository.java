package io.github.sourav108.texttolearn.job;

import java.time.Duration;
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

  /** A running job (QUEUED, OUTLINING or GENERATING) and its course. */
  public record ActiveJob(UUID jobId, UUID courseId) {}

  /**
   * The jobs this user requested that are still running (QUEUED, OUTLINING or GENERATING), oldest
   * first. Jobs the user only joined (via dedupe) are someone else's request and not listed.
   */
  public List<ActiveJob> activeJobsOf(UUID userId) {
    return jdbc.sql(
            """
            SELECT id AS job_id, course_id FROM jobs
            WHERE requested_by = :user AND status IN ('QUEUED', 'OUTLINING', 'GENERATING')
            ORDER BY created_at, id
            """)
        .param("user", userId)
        .query(ActiveJob.class)
        .list();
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

  /**
   * QUEUED → OUTLINING for jobs whose {@code course.requested} the relay just published, starting
   * the stuck-job clock ({@code last_progress_at}). Jobs that have already moved on are left alone.
   *
   * @return the jobs that changed
   */
  public List<UUID> markOutlining(List<UUID> jobIds) {
    if (jobIds.isEmpty()) {
      return List.of();
    }
    return jdbc.sql(
            """
            UPDATE jobs SET status = 'OUTLINING', started_at = COALESCE(started_at, now()),
                            last_progress_at = now()
            WHERE id IN (:ids) AND status = 'QUEUED'
            RETURNING id
            """)
        .param("ids", jobIds)
        .query(UUID.class)
        .list();
  }

  /**
   * QUEUED or OUTLINING → GENERATING when the outline of this course's job arrives, with the number
   * of lessons it fans out, restarting the stuck-job clock ({@code last_progress_at}). QUEUED is
   * accepted because the outline can arrive before the relay's transaction marking OUTLINING
   * commits.
   *
   * @return false for a duplicate or stale event (job already past outlining, or not this course's)
   */
  public boolean startGenerating(UUID jobId, UUID courseId, int totalLessons) {
    return jdbc.sql(
                """
                UPDATE jobs SET status = 'GENERATING', total_lessons = :total,
                                started_at = COALESCE(started_at, now()),
                                last_progress_at = now()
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

  /**
   * QUEUED, OUTLINING or GENERATING → FAILED if the job has made no progress for {@code maxAge}:
   * nothing since relay publish (QUEUED → OUTLINING), the outline (→ GENERATING) or the last lesson
   * result for that long, or, for a job still QUEUED, created that long ago.
   *
   * @return the job's course if this call failed it
   */
  public Optional<UUID> failIfNoProgressFor(UUID jobId, Duration maxAge) {
    return jdbc.sql(
            """
            UPDATE jobs SET status = 'FAILED', error = :error, finished_at = now()
            WHERE id = :id AND status IN ('QUEUED', 'OUTLINING', 'GENERATING')
              AND COALESCE(last_progress_at, created_at) < now() - make_interval(secs => :seconds)
            RETURNING course_id
            """)
        .param("id", jobId)
        .param("seconds", maxAge.toSeconds())
        .param("error", "TIMED_OUT: no progress for " + maxAge)
        .query(UUID.class)
        .optional();
  }

  private static String truncate(String error) {
    return error.length() <= MAX_ERROR_LENGTH ? error : error.substring(0, MAX_ERROR_LENGTH);
  }

  /** A job's lesson counters after a lesson result was counted. */
  public record Progress(int totalLessons, int doneLessons, int failedLessons) {
    public boolean allIn() {
      return doneLessons + failedLessons >= totalLessons;
    }
  }

  /**
   * Counts one lesson result (succeeded or failed) for a GENERATING job of this course, and records
   * it as the job's last progress (the stuck-job guard measures from it). Call only when the
   * lesson's own conditional update changed a row, in the same transaction, so each lesson is
   * counted once. Concurrent callers serialise on the job row.
   *
   * @return the counters after this result, or empty if the job is not GENERATING
   */
  public Optional<Progress> countLessonResult(UUID jobId, UUID courseId, boolean succeeded) {
    return jdbc.sql(
            """
            UPDATE jobs SET done_lessons = done_lessons + :done,
                            failed_lessons = failed_lessons + :failed,
                            last_progress_at = now()
            WHERE id = :id AND course_id = :course AND kind = 'COURSE' AND status = 'GENERATING'
            RETURNING total_lessons, done_lessons, failed_lessons
            """)
        .param("id", jobId)
        .param("course", courseId)
        .param("done", succeeded ? 1 : 0)
        .param("failed", succeeded ? 0 : 1)
        .query(Progress.class)
        .optional();
  }

  /**
   * GENERATING → {@code status} (COMPLETED, PARTIAL or FAILED) once every lesson result is in.
   *
   * @return false if the job already finished or still has lessons outstanding
   */
  public boolean finish(UUID jobId, String status, String error) {
    return jdbc.sql(
                """
                UPDATE jobs SET status = :status, error = :error, finished_at = now()
                WHERE id = :id AND status = 'GENERATING'
                  AND done_lessons + failed_lessons >= total_lessons
                """)
            .param("id", jobId)
            .param("status", status)
            .param("error", error == null ? null : truncate(error))
            .update()
        == 1;
  }

  private static final String SELECT_VIEW =
      """
      SELECT j.id, j.kind, j.status, j.course_id, j.total_lessons, j.done_lessons,
             j.failed_lessons, j.error, j.created_at, j.started_at, j.finished_at
      FROM jobs j
      """;

  /** The job, without an access check. */
  public Optional<JobView> find(UUID jobId) {
    return jdbc.sql(SELECT_VIEW + "WHERE j.id = :id")
        .param("id", jobId)
        .query(JobView.class)
        .optional();
  }

  /** The job if the user requested it or is enrolled in its course. */
  public Optional<JobView> findVisible(UUID jobId, UUID userId) {
    return jdbc.sql(
            SELECT_VIEW
                + """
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
