package io.github.sourav108.texttolearn.lesson;

import io.github.sourav108.texttolearn.lesson.LessonRepository.StaleLesson;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Re-enqueues lessons that have sat in QUEUED with no result for {@code ttl.sweeper.queued-timeout}
 * (default 10 minutes), for example because a worker died mid-task and its record was lost to a
 * bug, or because the result was dead-lettered. Lessons have no GENERATING status: the API never
 * learns that a worker started one, so QUEUED covers both waiting and in progress.
 *
 * <ul>
 *   <li>{@code attempts < max-attempts}: one more delivery. {@code attempts + 1}, {@code queued_at}
 *       restarts the clock, and a new {@code lesson.requested} (envelope {@code attempt} = the new
 *       count) goes through the outbox in the same transaction.
 *   <li>Otherwise the lesson becomes FAILED ({@code TIMED_OUT}) and is counted like a worker's
 *       FAILED result, which can finish the job (PARTIAL or FAILED). So the sweeper ends every
 *       stuck lesson after at most {@code max-attempts} deliveries; it cannot loop forever.
 * </ul>
 *
 * <p>Only lessons whose course has a GENERATING job are swept: a job that is already finished (or
 * timed out by the stuck-job guard) has nothing left to wait for. A late result for a re-enqueued
 * lesson is still accepted (it is QUEUED at the same revision); the other delivery's result is then
 * ignored as a duplicate. Safe on several API replicas: lessons are locked {@code FOR UPDATE SKIP
 * LOCKED} and every change is conditional.
 */
@Component
public class LessonSweeper {

  private static final Logger log = LoggerFactory.getLogger(LessonSweeper.class);

  /** Runs per sweep, so one sweep cannot hold a scheduler thread forever. */
  private static final int MAX_BATCHES = 100;

  private final LessonRepository lessons;
  private final LessonTasks tasks;
  private final LessonCompletedService results;
  private final SweeperProperties props;
  private final TransactionTemplate tx;

  public LessonSweeper(
      LessonRepository lessons,
      LessonTasks tasks,
      LessonCompletedService results,
      SweeperProperties props,
      TransactionTemplate tx) {
    this.lessons = lessons;
    this.tasks = tasks;
    this.results = results;
    this.props = props;
    this.tx = tx;
  }

  /** What one sweep did. */
  public record Sweep(int requeued, int failed) {
    Sweep plus(Sweep o) {
      return new Sweep(requeued + o.requeued, failed + o.failed);
    }
  }

  @Scheduled(
      initialDelayString = "${ttl.sweeper.interval}",
      fixedDelayString = "${ttl.sweeper.interval}")
  public void run() {
    try {
      Sweep s = sweep();
      if (s.requeued() > 0 || s.failed() > 0) {
        log.warn("sweeper: {} stuck lessons re-enqueued, {} failed", s.requeued(), s.failed());
      }
    } catch (RuntimeException e) {
      // Database trouble: the next run tries again.
      log.warn("sweeper run failed: {}", e.toString());
    }
  }

  /** Sweeps until no stale lesson is left (or {@link #MAX_BATCHES} batches ran). */
  public Sweep sweep() {
    Sweep total = new Sweep(0, 0);
    for (int i = 0; i < MAX_BATCHES; i++) {
      Sweep batch = tx.execute(status -> sweepBatch());
      if (batch == null || batch.requeued() + batch.failed() == 0) {
        break;
      }
      total = total.plus(batch);
    }
    return total;
  }

  private Sweep sweepBatch() {
    int requeued = 0;
    int failed = 0;
    for (StaleLesson l : lessons.lockStaleQueued(props.queuedTimeout(), props.batchSize())) {
      if (l.attempts() < props.maxAttempts()) {
        if (requeue(l)) {
          requeued++;
        }
      } else if (fail(l)) {
        failed++;
      }
    }
    return new Sweep(requeued, failed);
  }

  private boolean requeue(StaleLesson l) {
    var task = lessons.task(l.id());
    var attempt = lessons.requeue(l.id(), l.revision(), props.maxAttempts());
    if (task.isEmpty() || attempt.isEmpty()) {
      return false;
    }
    tasks.enqueue(l.jobId(), l.courseId(), task.get(), attempt.get());
    log.info(
        "sweeper: lesson {} (job {}) had no result for {}: re-enqueued, attempt {} of {}",
        l.id(),
        l.jobId(),
        props.queuedTimeout(),
        attempt.get(),
        props.maxAttempts());
    return true;
  }

  private boolean fail(StaleLesson l) {
    String error =
        "TIMED_OUT: no result within "
            + props.queuedTimeout()
            + " after "
            + l.attempts()
            + " deliveries";
    if (!lessons.markFailed(l.id(), l.courseId(), l.revision(), error)) {
      return false;
    }
    results.countResult(l.jobId(), l.courseId(), l.id(), false);
    log.warn("sweeper: lesson {} (job {}) failed: {}", l.id(), l.jobId(), error);
    return true;
  }
}
