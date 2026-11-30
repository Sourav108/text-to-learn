package io.github.sourav108.texttolearn.support;

import org.springframework.jdbc.core.simple.JdbcClient;

/** Job helpers for tests that start several generations as one user. */
public final class TestJobs {

  private TestJobs() {}

  /**
   * Marks the user's running jobs COMPLETED, so their next new course is not refused as a second
   * active generation (409). For tests about something else (idempotency keys, quotas). The relay
   * leaves a job that has moved on alone, so this cannot be undone behind the test's back.
   */
  public static void finishRunning(JdbcClient jdbc, String auth0Sub) {
    jdbc.sql(
            """
            UPDATE jobs SET status = 'COMPLETED', finished_at = now()
            WHERE requested_by = (SELECT id FROM users WHERE auth0_sub = :sub)
              AND status IN ('QUEUED', 'OUTLINING', 'GENERATING')
            """)
        .param("sub", auth0Sub)
        .update();
  }
}
