package io.github.sourav108.texttolearn;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sourav108.texttolearn.support.Api;
import io.github.sourav108.texttolearn.support.IntegrationTest;
import io.github.sourav108.texttolearn.support.TestJwts;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceClientConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import tools.jackson.databind.json.JsonMapper;

/**
 * Redis is optional (rate limiting and the SSE fan-out fail open): the API must start, become ready
 * and accept requests when Redis is unreachable at boot, as when the Redis pod restarts during an
 * API rollout.
 */
@IntegrationTest
@Import(RedisDownAtStartIT.UnreachableRedis.class)
class RedisDownAtStartIT {

  /** Replaces the auto-configured factory: nothing listens on port 1. */
  @TestConfiguration(proxyBeanMethods = false)
  static class UnreachableRedis {
    @Bean
    LettuceConnectionFactory redisConnectionFactory() {
      return new LettuceConnectionFactory(
          new RedisStandaloneConfiguration("127.0.0.1", 1),
          LettuceClientConfiguration.builder()
              .commandTimeout(java.time.Duration.ofMillis(200))
              .build());
    }
  }

  @Value("${local.server.port}")
  private int port;

  @Autowired private JsonMapper json;

  @Test
  void startsReadyAndServesWithoutRedis() {
    Api api = new Api(port, json);
    assertThat(api.get("/actuator/health/readiness", null).statusCode()).isEqualTo(200);
    var created =
        api.postCourse(
            TestJwts.valid("auth0|no-redis-" + UUID.randomUUID()),
            UUID.randomUUID().toString(),
            "No Redis " + UUID.randomUUID());
    assertThat(created.statusCode()).as(created.body()).isEqualTo(202);
  }
}
