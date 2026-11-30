package io.github.sourav108.texttolearn.sse;

import java.util.UUID;

/**
 * A committed change to a job, fanned out to the SSE streams following it. Events are hints: a
 * stream re-reads Postgres whenever an event does not fit what it has already sent, so a lost or
 * reordered event can never leave a client with wrong state.
 */
public sealed interface JobEvent {

  UUID jobId();

  /** The job's status changed; streams send a fresh snapshot read from Postgres. */
  record StatusChanged(UUID jobId) implements JobEvent {}

  /**
   * A lesson of the job reached a terminal status ({@code SUCCEEDED} or {@code FAILED}), with the
   * job's counters right after it was counted.
   */
  record LessonFinished(
      UUID jobId,
      UUID lessonId,
      String status,
      int totalLessons,
      int doneLessons,
      int failedLessons)
      implements JobEvent {}
}
