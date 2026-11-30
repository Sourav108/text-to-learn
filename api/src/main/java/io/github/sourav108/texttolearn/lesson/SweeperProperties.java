package io.github.sourav108.texttolearn.lesson;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * The stuck-lesson sweeper ({@link LessonSweeper}).
 *
 * @param interval pause between runs
 * @param queuedTimeout a QUEUED lesson with no result for this long is re-enqueued (or failed)
 * @param maxAttempts deliveries per lesson ({@code lessons.attempts}, 1 at fan-out): below it the
 *     sweeper re-enqueues, at it the sweeper fails the lesson. Same default as the worker's
 *     in-process MAX_ATTEMPTS (3), but a separate bound: each delivery can itself make up to that
 *     many attempts in the worker.
 * @param batchSize lessons locked per transaction
 */
@ConfigurationProperties("ttl.sweeper")
public record SweeperProperties(
    Duration interval, Duration queuedTimeout, int maxAttempts, int batchSize) {

  public SweeperProperties {
    if (interval == null || !interval.isPositive()) {
      throw new IllegalArgumentException("ttl.sweeper.interval must be positive");
    }
    if (queuedTimeout == null || !queuedTimeout.isPositive()) {
      throw new IllegalArgumentException("ttl.sweeper.queued-timeout must be positive");
    }
    if (maxAttempts < 1) {
      throw new IllegalArgumentException("ttl.sweeper.max-attempts must be >= 1");
    }
    if (batchSize < 1) {
      throw new IllegalArgumentException("ttl.sweeper.batch-size must be >= 1");
    }
  }
}
