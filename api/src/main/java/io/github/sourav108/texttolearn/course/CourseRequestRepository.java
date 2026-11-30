package io.github.sourav108.texttolearn.course;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/**
 * The {@code course_requests} table (V7): what each decided {@code POST /courses} led to. Source of
 * the daily generation quota and the dedupe hit rate.
 */
@Repository
public class CourseRequestRepository {

  /** What a request led to. */
  public enum Outcome {
    GENERATED,
    RETRIED,
    DEDUPLICATED
  }

  private final JdbcClient jdbc;

  public CourseRequestRepository(JdbcClient jdbc) {
    this.jdbc = jdbc;
  }

  public void record(UUID userId, UUID courseId, UUID jobId, Outcome outcome) {
    jdbc.sql(
            """
            INSERT INTO course_requests (user_id, course_id, job_id, outcome)
            VALUES (:user, :course, :job, :outcome)
            """)
        .param("user", userId)
        .param("course", courseId)
        .param("job", jobId)
        .param("outcome", outcome.name())
        .update();
  }

  /**
   * Serialises a user's generation decisions until the transaction ends, so two concurrent requests
   * cannot both pass the daily quota with the last slot.
   */
  public void lockUser(UUID userId) {
    jdbc.sql("SELECT pg_advisory_xact_lock(hashtextextended(:k, 0))")
        .param("k", "generation-quota:" + userId)
        .query((rs, i) -> 1)
        .list();
  }

  /** New generations (GENERATED or RETRIED) by the user since {@code since}. */
  public int generationsSince(UUID userId, Instant since) {
    return jdbc.sql(
            """
            SELECT count(*) FROM course_requests
            WHERE user_id = :user AND created_at >= :since AND outcome IN ('GENERATED', 'RETRIED')
            """)
        .param("user", userId)
        .param("since", OffsetDateTime.ofInstant(since, ZoneOffset.UTC))
        .query(Integer.class)
        .single();
  }
}
