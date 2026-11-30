package io.github.sourav108.texttolearn.ratelimit;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;

/**
 * A token bucket in Redis (resources/redis/token_bucket.lua), atomic across API replicas.
 *
 * <p><b>Fails open:</b> if Redis is unavailable or slower than {@code spring.data.redis.timeout}
 * (200 ms), the request is allowed, a warning is logged and {@code ttl.ratelimit.fail.open} is
 * counted. A rate limiter that blocks every request when its store is down would turn a Redis
 * outage into an API outage; the daily generation quota (Postgres) still bounds LLM spend.
 */
@Component
public class RedisTokenBucket {

  private static final Logger log = LoggerFactory.getLogger(RedisTokenBucket.class);

  @SuppressWarnings("rawtypes")
  private static final RedisScript<List> SCRIPT =
      RedisScript.of(new ClassPathResource("redis/token_bucket.lua"), List.class);

  /** The outcome: allowed, or how long until a token is available. */
  public record Decision(boolean allowed, Duration retryAfter, boolean failedOpen) {
    static Decision allow() {
      return new Decision(true, Duration.ZERO, false);
    }
  }

  private final StringRedisTemplate redis;
  private final Counter failOpen;
  private final Counter limited;

  public RedisTokenBucket(StringRedisTemplate redis, MeterRegistry meters) {
    this.redis = redis;
    this.failOpen =
        Counter.builder("ttl.ratelimit.fail.open")
            .description("Requests allowed because Redis was unavailable")
            .register(meters);
    this.limited =
        Counter.builder("ttl.ratelimit.limited")
            .description("Requests refused by a token bucket")
            .register(meters);
  }

  /** Takes one token from bucket {@code key}, created full with {@code bucket.capacity()}. */
  public Decision take(String key, RateLimitProperties.Bucket bucket) {
    List<?> result;
    try {
      result =
          redis.execute(
              SCRIPT,
              List.of(key),
              String.valueOf(bucket.capacity()),
              String.valueOf(bucket.refillEvery().toMillis()));
    } catch (RuntimeException e) {
      failOpen.increment();
      log.warn(
          "rate limit check failed open (Redis unavailable): key={} error={}", key, e.toString());
      return new Decision(true, Duration.ZERO, true);
    }
    if (result == null || result.size() < 2) {
      failOpen.increment();
      log.warn("rate limit check failed open (unexpected script result {}): key={}", result, key);
      return new Decision(true, Duration.ZERO, true);
    }
    if (((Number) result.get(0)).longValue() == 1) {
      return Decision.allow();
    }
    limited.increment();
    return new Decision(false, Duration.ofMillis(((Number) result.get(1)).longValue()), false);
  }
}
