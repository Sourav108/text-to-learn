package io.github.sourav108.texttolearn.job;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * {@code maxAge}: a running job with no progress for this long (no lesson result; before the first
 * result, since its creation) is resolved as FAILED the next time it is read (see {@link
 * StaleJobGuard}). A bound on stuck jobs until the Milestone 3 sweeper, not a replacement for it.
 */
@ConfigurationProperties("ttl.jobs")
public record JobProperties(Duration maxAge) {

  public JobProperties {
    if (maxAge == null || maxAge.isNegative() || maxAge.isZero()) {
      throw new IllegalArgumentException("ttl.jobs.max-age must be positive");
    }
  }
}
