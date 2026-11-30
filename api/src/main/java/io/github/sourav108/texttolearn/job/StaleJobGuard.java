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
 * Bounds stuck jobs. The lesson sweeper ({@code LessonSweeper}) ends stuck lessons, but only while
 * a job is GENERATING: it cannot see a job stuck before its lessons exist (QUEUED or OUTLINING,
 * e.g. after a lost or dead-lettered {@code course.outlined}). So a non-terminal job that has made
 * no progress for {@code ttl.jobs.max-age} (default 1h) is resolved as FAILED when it is read. The
 * clock ({@code last_progress_at}) starts at relay publish (the relay publishes {@code
 * course.requested}: QUEUED → OUTLINING), and restarts when the outline arrives (→ GENERATING) and
 * at every lesson result, so time before relay publish does not count (time waiting in Kafka for a
 * worker does: the API never learns when a worker consumes a task), and a job that is slowly but
 * steadily getting results is not timed out. A job still QUEUED is measured from its creation. The
 * reads are {@code GET /jobs/{id}}, {@code GET /jobs/{id}/events}, {@code GET /courses/{id}}, and a
 * {@code POST /courses} that would join it. Its course becomes FAILED too, so the next request for
 * the topic retries it.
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
