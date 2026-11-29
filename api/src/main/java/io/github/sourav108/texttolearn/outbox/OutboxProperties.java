package io.github.sourav108.texttolearn.outbox;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Relay tuning. {@code pollInterval}: pause between relay runs when the outbox is empty. {@code
 * batchSize}: rows locked and published per transaction. {@code sendTimeout}: how long a batch
 * waits for broker acknowledgements (above the producer's delivery.timeout.ms). {@code retention}:
 * published rows older than this are deleted every {@code cleanupInterval}.
 */
@ConfigurationProperties("ttl.outbox")
public record OutboxProperties(
    Duration pollInterval,
    int batchSize,
    Duration sendTimeout,
    Duration retention,
    Duration cleanupInterval) {

  public OutboxProperties {
    positive(pollInterval, "poll-interval");
    positive(sendTimeout, "send-timeout");
    positive(retention, "retention");
    positive(cleanupInterval, "cleanup-interval");
    if (batchSize < 1) {
      throw new IllegalArgumentException("ttl.outbox.batch-size must be >= 1");
    }
  }

  private static void positive(Duration d, String name) {
    if (d == null || d.isNegative() || d.isZero()) {
      throw new IllegalArgumentException("ttl.outbox." + name + " must be positive");
    }
  }
}
