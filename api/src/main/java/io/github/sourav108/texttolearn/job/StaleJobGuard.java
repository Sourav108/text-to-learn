package io.github.sourav108.texttolearn.job;

import io.github.sourav108.texttolearn.course.CourseRepository;
import io.github.sourav108.texttolearn.sse.JobEvent;
import io.github.sourav108.texttolearn.sse.JobEventBus;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Bounds stuck jobs until the Milestone 3 sweeper. If a lesson result is lost, nothing would ever
 * finish its job; instead, a non-terminal job that has made no progress for {@code
 * ttl.jobs.max-age} (default 1h) is resolved as FAILED when it is read. Progress is its most recent
 * lesson result ({@code last_progress_at}), or its creation before the first result, so a job that
 * is slowly but steadily getting results is never timed out. The reads are {@code GET /jobs/{id}},
 * {@code GET /jobs/{id}/events}, {@code GET /courses/{id}}, and a {@code POST /courses} that would
 * join it. Its course becomes FAILED too, so the next request for the topic retries it.
 *
 * <p>There is no scheduler: a job nobody reads stays as it is. The transition is one conditional
 * UPDATE, so it is safe against a concurrent finish; a late lesson result for the failed job is
 * stored but never reopens it (lesson results only count against GENERATING jobs).
 */
@Component
public class StaleJobGuard {

  private static final Logger log = LoggerFactory.getLogger(StaleJobGuard.class);

  private final JobRepository jobs;
  private final CourseRepository courses;
  private final JobEventBus bus;
  private final JobProperties props;

  public StaleJobGuard(
      JobRepository jobs, CourseRepository courses, JobEventBus bus, JobProperties props) {
    this.jobs = jobs;
    this.courses = courses;
    this.bus = bus;
    this.props = props;
  }

  /**
   * Fails {@code jobId} if it is still running and has made no progress for the max age. Joins the
   * caller's transaction if there is one.
   *
   * @return true if this call failed the job
   */
  @Transactional
  public boolean resolve(UUID jobId) {
    Optional<UUID> courseId = jobs.failIfNoProgressFor(jobId, props.maxAge());
    if (courseId.isEmpty()) {
      return false;
    }
    courses.markFailed(courseId.get());
    bus.publishAfterCommit(new JobEvent.StatusChanged(jobId));
    log.warn(
        "job {} made no progress for {}: failed (course {})",
        jobId,
        props.maxAge(),
        courseId.get());
    return true;
  }
}
