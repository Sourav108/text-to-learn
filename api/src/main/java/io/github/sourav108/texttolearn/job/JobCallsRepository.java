package io.github.sourav108.texttolearn.job;

import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

/** Reads {@link JobCalls}: a job's rows in {@code llm_calls}, and its lessons' providers. */
@Repository
public class JobCallsRepository {

  /**
   * Most calls returned for one job. A 30-lesson course with every task at its worst (3 deliveries
   * × 3 attempts × 2 calls) is 540; past this the oldest are returned.
   */
  static final int MAX_CALLS = 2000;

  private final JdbcClient jdbc;

  public JobCallsRepository(JdbcClient jdbc) {
    this.jdbc = jdbc;
  }

  /** The job's calls and served-by list, read in one transaction so they agree. */
  @Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ)
  public JobCalls load(UUID jobId, UUID courseId) {
    List<JobCalls.Call> calls =
        jdbc.sql(
                """
                SELECT event_id, seq, lesson_id, purpose, provider, model, outcome, latency_ms,
                       prompt_tokens, completion_tokens, created_at
                FROM llm_calls WHERE job_id = :job
                ORDER BY id
                LIMIT :max
                """)
            .param("job", jobId)
            .param("max", MAX_CALLS)
            .query(JobCalls.Call.class)
            .list();
    // Lessons belong to the course, so this is right only for the course's latest job; for a
    // superseded job (the course was retried) it would describe the newer one, so it is empty.
    List<JobCalls.Served> served =
        jdbc.sql(
                """
                SELECT l.id AS lesson_id, l.generated_by_provider AS provider,
                       l.generated_by_model AS model
                FROM lessons l
                JOIN modules m ON m.id = l.module_id
                WHERE l.course_id = :course AND l.status = 'SUCCEEDED'
                  AND l.generated_by_provider IS NOT NULL
                  AND :job = (SELECT j.id FROM jobs j
                              WHERE j.course_id = :course AND j.kind = 'COURSE'
                              ORDER BY j.created_at DESC, j.id DESC LIMIT 1)
                ORDER BY m.position, l.position
                """)
            .param("course", courseId)
            .param("job", jobId)
            .query(JobCalls.Served.class)
            .list();
    return new JobCalls(jobId, calls, served);
  }
}
