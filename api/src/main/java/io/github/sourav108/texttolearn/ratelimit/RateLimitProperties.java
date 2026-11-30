package io.github.sourav108.texttolearn.ratelimit;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Abuse and quota guards on {@code POST /courses}.
 *
 * @param courseRequests the per-user token bucket (Redis): every request, joins included
 * @param dailyGenerations new generations (GENERATED or RETRIED) per user per UTC day (Postgres)
 */
@ConfigurationProperties("ttl.rate-limit")
public record RateLimitProperties(Bucket courseRequests, int dailyGenerations) {

  /** A burst of {@code capacity}, refilled at one token per {@code refillEvery}. */
  public record Bucket(int capacity, Duration refillEvery) {
    public Bucket {
      if (capacity < 1) {
        throw new IllegalArgumentException("ttl.rate-limit.course-requests.capacity must be >= 1");
      }
      if (refillEvery == null || !refillEvery.isPositive()) {
        throw new IllegalArgumentException(
            "ttl.rate-limit.course-requests.refill-every must be positive");
      }
    }
  }

  public RateLimitProperties {
    if (courseRequests == null) {
      throw new IllegalArgumentException("ttl.rate-limit.course-requests is required");
    }
    if (dailyGenerations < 1) {
      throw new IllegalArgumentException("ttl.rate-limit.daily-generations must be >= 1");
    }
  }
}
