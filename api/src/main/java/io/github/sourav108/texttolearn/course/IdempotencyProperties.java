package io.github.sourav108.texttolearn.course;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Idempotency-Key retention. A key older than {@code ttl} is ignored on lookup and can be reused;
 * the cleanup job deletes expired rows every {@code cleanupInterval}, {@code cleanupBatchSize} rows
 * per statement.
 */
@ConfigurationProperties("ttl.idempotency")
public record IdempotencyProperties(Duration ttl, Duration cleanupInterval, int cleanupBatchSize) {

  public IdempotencyProperties {
    if (ttl == null || ttl.isNegative() || ttl.isZero()) {
      throw new IllegalArgumentException("ttl.idempotency.ttl must be positive");
    }
    if (cleanupInterval == null || cleanupInterval.isNegative() || cleanupInterval.isZero()) {
      throw new IllegalArgumentException("ttl.idempotency.cleanup-interval must be positive");
    }
    if (cleanupBatchSize < 1) {
      throw new IllegalArgumentException("ttl.idempotency.cleanup-batch-size must be >= 1");
    }
  }
}
