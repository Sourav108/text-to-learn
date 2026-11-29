package io.github.sourav108.texttolearn.course;

import java.time.Duration;
import java.util.Arrays;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/**
 * Stored outcomes of {@code POST /courses}, keyed by (user, Idempotency-Key). Rows older than the
 * TTL are treated as absent everywhere, so expiry is exact even before the cleanup job runs.
 */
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

  /** The live (unexpired) entry for this key, if any. */
  public Optional<Entry> find(UUID userId, String key, Duration ttl) {
    return jdbc.sql(
            """
            SELECT request_hash, job_id, course_id, deduplicated
            FROM idempotency_keys
            WHERE user_id = :user AND idempotency_key = :key
              AND created_at > now() - make_interval(secs => CAST(:ttl AS double precision))
            """)
        .param("user", userId)
        .param("key", key)
        .param("ttl", ttl.toSeconds())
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
   * Records the outcome for this key. An expired row for the same key is overwritten.
   *
   * @return false if a live row exists, i.e. a concurrent request with the same key committed
   *     first; the caller must roll back and replay that request's response
   */
  public boolean claim(
      UUID userId, String key, byte[] requestHash, CourseRequestResult result, Duration ttl) {
    return jdbc.sql(
                """
                INSERT INTO idempotency_keys
                    (user_id, idempotency_key, request_hash, job_id, course_id, deduplicated)
                VALUES (:user, :key, :hash, :job, :course, :dedup)
                ON CONFLICT (user_id, idempotency_key) DO UPDATE
                    SET request_hash = EXCLUDED.request_hash,
                        job_id = EXCLUDED.job_id,
                        course_id = EXCLUDED.course_id,
                        deduplicated = EXCLUDED.deduplicated,
                        created_at = now()
                    WHERE idempotency_keys.created_at
                          <= now() - make_interval(secs => CAST(:ttl AS double precision))
                """)
            .param("user", userId)
            .param("key", key)
            .param("hash", requestHash)
            .param("job", result.jobId())
            .param("course", result.courseId())
            .param("dedup", result.deduplicated())
            .param("ttl", ttl.toSeconds())
            .update()
        == 1;
  }

  /** Deletes up to {@code batchSize} expired rows; returns how many were deleted. */
  public int deleteExpired(Duration ttl, int batchSize) {
    return jdbc.sql(
            """
            DELETE FROM idempotency_keys
            WHERE ctid IN (
                SELECT ctid FROM idempotency_keys
                WHERE created_at <= now() - make_interval(secs => CAST(:ttl AS double precision))
                LIMIT :batch)
            """)
        .param("ttl", ttl.toSeconds())
        .param("batch", batchSize)
        .update();
  }
}
