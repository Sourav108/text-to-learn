package io.github.sourav108.texttolearn.ratelimit;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sourav108.texttolearn.support.Api;
import io.github.sourav108.texttolearn.support.IntegrationTest;
import io.github.sourav108.texttolearn.support.TestJobs;
import io.github.sourav108.texttolearn.support.TestJwts;
import io.micrometer.core.instrument.MeterRegistry;
import java.net.http.HttpResponse;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.TestPropertySource;
import org.testcontainers.containers.GenericContainer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * The guards on POST /courses, in a context of their own with small limits (4-token bucket that
 * refills hourly, 2 generations a day), so the shared test context keeps its high limits. That
 * context also has its own Redis, which the fail-open test pauses.
 */
@IntegrationTest
@TestPropertySource(
    properties = {
      "ttl.rate-limit.course-requests.capacity=4",
      "ttl.rate-limit.course-requests.refill-every=PT1H",
      "ttl.rate-limit.daily-generations=2"
    })
class RateLimitIT {

  @Value("${local.server.port}")
  private int port;

  @Autowired private JsonMapper json;
  @Autowired private JdbcClient jdbc;
  @Autowired private GenericContainer<?> redis;
  @Autowired private MeterRegistry meters;

  private Api api;

  @BeforeEach
  void setUp() {
    api = new Api(port, json);
  }

  private static String user() {
    return TestJwts.valid("auth0|rl-" + UUID.randomUUID());
  }

  private static String key() {
    return UUID.randomUUID().toString();
  }

  private static void assertTooManyRequests(
      HttpResponse<String> r, long maxRetryAfter, String detail) {
    assertThat(r.statusCode()).as(r.body()).isEqualTo(429);
    long retryAfter = Long.parseLong(r.headers().firstValue("Retry-After").orElseThrow());
    assertThat(retryAfter).isBetween(1L, maxRetryAfter);
    assertThat(r.body()).contains(detail).contains("\"retryAfterSeconds\":" + retryAfter);
  }

  private String outcomes(String topic) {
    return String.join(
        ",",
        jdbc.sql(
                """
                SELECT r.outcome FROM course_requests r JOIN courses c ON c.id = r.course_id
                WHERE c.topic_display = :t ORDER BY r.id
                """)
            .param("t", topic)
            .query(String.class)
            .list());
  }

  @Test
  void everyRequestTakesAToken_joinsIncluded_andAReplayIsFree() {
    String topic = "Bucket topic " + UUID.randomUUID();
    assertThat(api.postCourse(user(), key(), topic).statusCode()).isEqualTo(202);

    String bob = user();
    String firstKey = key();
    assertThat(api.postCourse(bob, firstKey, topic).statusCode()).isEqualTo(202);
    for (int i = 0; i < 3; i++) {
      assertThat(api.postCourse(bob, key(), topic).statusCode()).isEqualTo(202);
    }
    assertTooManyRequests(api.postCourse(bob, key(), topic), 3600, "Too many course requests");

    // An idempotent replay returns the stored response without a token.
    assertThat(api.postCourse(bob, firstKey, topic).statusCode()).isEqualTo(202);
    // Another user has a bucket of their own.
    assertThat(api.postCourse(user(), key(), topic).statusCode()).isEqualTo(202);
    assertThat(outcomes(topic))
        .isEqualTo("GENERATED,DEDUPLICATED,DEDUPLICATED,DEDUPLICATED,DEDUPLICATED,DEDUPLICATED");
  }

  @Test
  void theDailyQuotaCountsNewGenerationsOnly() {
    String existing = "Quota existing " + UUID.randomUUID();
    assertThat(api.postCourse(user(), key(), existing).statusCode()).isEqualTo(202);

    String carolSub = "auth0|rl-" + UUID.randomUUID();
    String carol = TestJwts.valid(carolSub);
    String over = "Quota third " + UUID.randomUUID();
    // Each generation finishes before the next, so only the quota (not the one-active rule)
    // applies.
    assertThat(api.postCourse(carol, key(), "Quota one " + UUID.randomUUID()).statusCode())
        .isEqualTo(202);
    TestJobs.finishRunning(jdbc, carolSub);
    assertThat(api.postCourse(carol, key(), "Quota two " + UUID.randomUUID()).statusCode())
        .isEqualTo(202);
    TestJobs.finishRunning(jdbc, carolSub);
    assertTooManyRequests(api.postCourse(carol, key(), over), 86_400, "Daily limit of 2");
    // Refused, so its course was never created (the deciding transaction rolled back).
    assertThat(
            jdbc.sql("SELECT count(*) FROM courses WHERE topic_display = :t")
                .param("t", over)
                .query(Integer.class)
                .single())
        .isZero();

    // Joining an existing course is not a generation: still allowed.
    HttpResponse<String> join = api.postCourse(carol, key(), existing);
    assertThat(join.statusCode()).isEqualTo(202);
    assertThat(api.body(join).get("deduplicated").asBoolean()).isTrue();
  }

  @Test
  void redisUnavailableFailsOpenAndKeepsTheApiReady() {
    String topic = "Fail open " + UUID.randomUUID();
    String dave = user();
    double before = meters.counter("ttl.ratelimit.fail.open").count();
    redis.getDockerClient().pauseContainerCmd(redis.getContainerId()).exec();
    try {
      // More requests than the bucket holds: every one allowed, each delayed at most the timeout.
      long start = System.nanoTime();
      for (int i = 0; i < 6; i++) {
        HttpResponse<String> r = api.postCourse(dave, key(), topic);
        assertThat(r.statusCode()).as(r.body()).isEqualTo(202);
      }
      assertThat((System.nanoTime() - start) / 1_000_000).isLessThan(6 * 2_000L);
      assertThat(meters.counter("ttl.ratelimit.fail.open").count() - before).isEqualTo(6);

      // Readiness does not depend on Redis; the dependencies group shows it down.
      assertThat(api.get("/actuator/health/readiness", null).statusCode()).isEqualTo(200);
      HttpResponse<String> health = api.get("/actuator/health/dependencies", null);
      assertThat(health.statusCode()).isEqualTo(503);
      JsonNode body = api.body(health);
      assertThat(body.get("status").asString()).isEqualTo("DOWN");
    } finally {
      redis.getDockerClient().unpauseContainerCmd(redis.getContainerId()).exec();
    }
    // Back to normal once Redis is: limits apply again.
    String erin = user();
    for (int i = 0; i < 4; i++) {
      assertThat(api.postCourse(erin, key(), topic).statusCode()).isEqualTo(202);
    }
    assertThat(api.postCourse(erin, key(), topic).statusCode()).isEqualTo(429);
    assertThat(api.get("/actuator/health/dependencies", null).statusCode()).isEqualTo(200);
  }
}
