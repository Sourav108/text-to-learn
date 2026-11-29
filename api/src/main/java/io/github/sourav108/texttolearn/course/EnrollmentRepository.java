package io.github.sourav108.texttolearn.course;

import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/** Per-user access to shared courses. */
@Repository
public class EnrollmentRepository {

  private final JdbcClient jdbc;

  public EnrollmentRepository(JdbcClient jdbc) {
    this.jdbc = jdbc;
  }

  /** Enrols the user if not already enrolled; an existing enrollment is left unchanged. */
  public void enrollIfAbsent(UUID userId, UUID courseId, UUID viaJobId, boolean deduplicated) {
    jdbc.sql(
            """
            INSERT INTO enrollments (user_id, course_id, via_job_id, deduplicated)
            VALUES (:user, :course, :job, :dedup)
            ON CONFLICT (user_id, course_id) DO NOTHING
            """)
        .param("user", userId)
        .param("course", courseId)
        .param("job", viaJobId)
        .param("dedup", deduplicated)
        .update();
  }

  /** Enrols the user as the one whose request started generation (also after a failed attempt). */
  public void enrollAsGenerator(UUID userId, UUID courseId, UUID jobId) {
    jdbc.sql(
            """
            INSERT INTO enrollments (user_id, course_id, via_job_id, deduplicated)
            VALUES (:user, :course, :job, false)
            ON CONFLICT (user_id, course_id)
            DO UPDATE SET via_job_id = EXCLUDED.via_job_id, deduplicated = false
            """)
        .param("user", userId)
        .param("course", courseId)
        .param("job", jobId)
        .update();
  }

  /**
   * Points every enrollment in a course at {@code jobId}. Used when a FAILED course is retried, so
   * no enrollee is left following the superseded job. Runs under the course row lock.
   */
  public int repointCourse(UUID courseId, UUID jobId) {
    return jdbc.sql("UPDATE enrollments SET via_job_id = :job WHERE course_id = :course")
        .param("course", courseId)
        .param("job", jobId)
        .update();
  }
}
