package io.github.sourav108.texttolearn.course;

import java.util.Arrays;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/** Stored outcomes of {@code POST /courses}, keyed by (user, Idempotency-Key). */
@Repository
public class IdempotencyRepository {

  /** The stored request fingerprint and the response it produced. */
  public record Entry(byte[] requestHash, CourseRequestResult result) {
    public boolean matches(byte[] otherHash) {
      return Arrays.equals(requestHash, otherHash);
    }
  }

  private final JdbcClient jdbc;

  public IdempotencyRepository(JdbcClient jdbc) {
    this.jdbc = jdbc;
  }

  public Optional<Entry> find(UUID userId, String key) {
    return jdbc.sql(
            """
            SELECT request_hash, job_id, course_id, deduplicated
            FROM idempotency_keys WHERE user_id = :user AND idempotency_key = :key
            """)
        .param("user", userId)
        .param("key", key)
        .query((rs, i) ->
            new Entry(
                rs.getBytes("request_hash"),
                new CourseRequestResult(
                    rs.getObject("job_id", UUID.class),
                    rs.getObject("course_id", UUID.class),
                    rs.getBoolean("deduplicated"))))
        .optional();
  }

  /**
   * Records the outcome. Throws {@link org.springframework.dao.DuplicateKeyException} if the key
   * was stored concurrently.
   */
  public void insert(UUID userId, String key, byte[] requestHash, CourseRequestResult result) {
    jdbc.sql(
            """
            INSERT INTO idempotency_keys
                (user_id, idempotency_key, request_hash, job_id, course_id, deduplicated)
            VALUES (:user, :key, :hash, :job, :course, :dedup)
            """)
        .param("user", userId)
        .param("key", key)
        .param("hash", requestHash)
        .param("job", result.jobId())
        .param("course", result.courseId())
        .param("dedup", result.deduplicated())
        .update();
  }
}
