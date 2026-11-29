package io.github.sourav108.texttolearn.sse;

import io.github.sourav108.texttolearn.job.JobRepository;
import io.github.sourav108.texttolearn.job.JobView;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

/** Reads {@link JobSnapshot}s. */
@Repository
public class JobSnapshots {

  private final JobRepository jobs;
  private final JdbcClient jdbc;

  public JobSnapshots(JobRepository jobs, JdbcClient jdbc) {
    this.jobs = jobs;
    this.jdbc = jdbc;
  }

  /** The job and its lessons, read in one transaction so they agree with each other. */
  @Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ)
  public Optional<JobSnapshot> load(UUID jobId) {
    Optional<JobView> job = jobs.find(jobId);
    if (job.isEmpty()) {
      return Optional.empty();
    }
    // Lessons belong to the course; only its latest COURSE job is generating them.
    List<JobSnapshot.LessonState> lessons =
        jdbc.sql(
                """
                SELECT l.id, l.module_id, m.position AS module_position, l.position, l.title,
                       l.status
                FROM lessons l
                JOIN modules m ON m.id = l.module_id
                WHERE l.course_id = :course
                  AND :job = (SELECT j.id FROM jobs j
                              WHERE j.course_id = :course AND j.kind = 'COURSE'
                              ORDER BY j.created_at DESC, j.id DESC LIMIT 1)
                ORDER BY m.position, l.position
                """)
            .param("course", job.get().courseId())
            .param("job", jobId)
            .query(JobSnapshot.LessonState.class)
            .list();
    return Optional.of(new JobSnapshot(job.get(), lessons));
  }
}
