package io.github.sourav108.texttolearn.sse;

import io.github.sourav108.texttolearn.job.JobView;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * Everything a client needs to render a job's progress, read from Postgres: the job (status and
 * counters) and the status of every lesson it generates. Sent on connect and after every status
 * change, so a client never depends on replaying missed events.
 *
 * <p>{@code lessons} is empty until the outline is stored (job GENERATING), and for a job that a
 * later retry of the course superseded.
 */
public record JobSnapshot(JobView job, List<LessonState> lessons) {

  /** Statuses after which a job never changes. */
  public static final Set<String> TERMINAL = Set.of("COMPLETED", "PARTIAL", "FAILED", "CANCELLED");

  public JobSnapshot {
    lessons = List.copyOf(lessons);
  }

  public boolean terminal() {
    return TERMINAL.contains(job.status());
  }

  /** One lesson's place in the course and its status. */
  public record LessonState(
      UUID id, UUID moduleId, int modulePosition, int position, String title, String status) {}
}
