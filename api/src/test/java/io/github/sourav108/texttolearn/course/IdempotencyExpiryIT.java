package io.github.sourav108.texttolearn.course;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sourav108.texttolearn.support.Api;
import io.github.sourav108.texttolearn.support.IntegrationTest;
import io.github.sourav108.texttolearn.support.TestJobs;
import io.github.sourav108.texttolearn.support.TestJwts;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@IntegrationTest
class IdempotencyExpiryIT {

  @Value("${local.server.port}")
  private int port;

  @Autowired private JsonMapper json;
  @Autowired private JdbcClient jdbc;
  @Autowired private IdempotencyCleanup cleanup;
  @Autowired private IdempotencyProperties props;

  private Api api;
  private String sub;
  private String token;

  @BeforeEach
  void setUp() {
    api = new Api(port, json);
    sub = "auth0|expiry-" + UUID.randomUUID();
    token = TestJwts.valid(sub);
  }

  @Test
  void ttlIsTwentyFourHours() {
    assertThat(props.ttl()).isEqualTo(Duration.ofHours(24));
  }

  @Test
  void aKeyIsLiveJustBeforeTheTtl() {
    String key = UUID.randomUUID().toString();
    TestJobs.finishRunning(jdbc, sub);
    api.postCourse(token, key, "Topic " + UUID.randomUUID());
    age(key, Duration.ofHours(23).plusMinutes(59));

    TestJobs.finishRunning(jdbc, sub);
    assertThat(api.postCourse(token, key, "Another " + UUID.randomUUID()).statusCode())
        .isEqualTo(422);
  }

  @Test
  void anExpiredKeyCanBeReusedForANewRequest() {
    String key = UUID.randomUUID().toString();
    TestJobs.finishRunning(jdbc, sub);
    JsonNode first = api.body(api.postCourse(token, key, "Topic " + UUID.randomUUID()));
    age(key, Duration.ofHours(25));

    TestJobs.finishRunning(jdbc, sub);
    HttpResponse<String> reuse = api.postCourse(token, key, "Different " + UUID.randomUUID());

    assertThat(reuse.statusCode()).isEqualTo(202);
    JsonNode second = api.body(reuse);
    assertThat(second.get("courseId")).isNotEqualTo(first.get("courseId"));
    // The row now belongs to the new request and is fresh again.
    assertThat(rowCount(key)).isEqualTo(1);
    TestJobs.finishRunning(jdbc, sub);
    assertThat(api.postCourse(token, key, "Yet another " + UUID.randomUUID()).statusCode())
        .isEqualTo(422);
  }

  @Test
  void cleanupDeletesOnlyExpiredKeys() {
    String expired = UUID.randomUUID().toString();
    String live = UUID.randomUUID().toString();
    TestJobs.finishRunning(jdbc, sub);
    api.postCourse(token, expired, "Topic " + UUID.randomUUID());
    TestJobs.finishRunning(jdbc, sub);
    api.postCourse(token, live, "Topic " + UUID.randomUUID());
    age(expired, Duration.ofHours(25));

    int deleted = cleanup.run();

    assertThat(deleted).isGreaterThanOrEqualTo(1);
    assertThat(rowCount(expired)).isZero();
    assertThat(rowCount(live)).isEqualTo(1);
  }

  private void age(String key, Duration by) {
    jdbc.sql(
            """
            UPDATE idempotency_keys
            SET created_at = now() - make_interval(secs => CAST(:secs AS double precision))
            WHERE idempotency_key = :key
              AND user_id = (SELECT id FROM users WHERE auth0_sub = :sub)
            """)
        .param("secs", by.toSeconds())
        .param("key", key)
        .param("sub", sub)
        .update();
  }

  private int rowCount(String key) {
    return jdbc.sql(
            """
            SELECT count(*) FROM idempotency_keys
            WHERE idempotency_key = :key
              AND user_id = (SELECT id FROM users WHERE auth0_sub = :sub)
            """)
        .param("key", key)
        .param("sub", sub)
        .query(Integer.class)
        .single();
  }
}
