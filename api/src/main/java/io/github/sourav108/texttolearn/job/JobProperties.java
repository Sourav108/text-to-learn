package io.github.sourav108.texttolearn.job;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * {@code maxAge}: a running job with no progress for this long (since relay publish, the outline or
 * the last lesson result; while QUEUED, since its creation) is resolved as FAILED the next time it
 * is read (see {@link StaleJobGuard}). Covers what the lesson sweeper cannot see: a job stuck
 * before its lessons exist.
 */
@ConfigurationProperties("ttl.jobs")
public record JobProperties(Duration maxAge) {

  public JobProperties {
    if (maxAge == null || maxAge.isNegative() || maxAge.isZero()) {
      throw new IllegalArgumentException("ttl.jobs.max-age must be positive");
    }
  }
}
