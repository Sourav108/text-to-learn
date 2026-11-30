package io.github.sourav108.texttolearn.cost;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sourav108.texttolearn.event.Topics;
import io.github.sourav108.texttolearn.support.Api;
import io.github.sourav108.texttolearn.support.GeneratingCourse;
import io.github.sourav108.texttolearn.support.IntegrationTest;
import io.github.sourav108.texttolearn.support.KafkaTestClient;
import io.github.sourav108.texttolearn.support.TestJwts;
import java.math.BigDecimal;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * LLM calls from result events land in llm_calls with an estimated cost, and the admin cost report
 * sums them with dedupe savings. Model names are unique per test run (the price table matches by
 * prefix), so report rows for them are exact even though the database is shared with other tests.
 */
@IntegrationTest
class CostTrackingIT {

  private static final Duration TIMEOUT = Duration.ofSeconds(20);

  @Value("${local.server.port}")
  private int port;

  @Autowired private JsonMapper json;
  @Autowired private JdbcClient jdbc;
  @Autowired private KafkaTestClient kafka;

  private Api api;
  private GeneratingCourse course;
  private String priced;
  private String unpriced;
  private Instant start;

  @BeforeEach
  void setUp() {
    start = Instant.now().minusSeconds(1);
    api = new Api(port, json);
    course = GeneratingCourse.start(api, json, kafka, jdbc);
    String run = UUID.randomUUID().toString().substring(0, 8);
    priced = "gemini-3.1-flash-lite-test-" + run; // $0.25 in / $1.50 out per 1M
    unpriced = "gemini-unknown-test-" + run;
  }

  private ObjectNode call(String model, String outcome, int in, int out) {
    ObjectNode c = json.createObjectNode();
    c.put("purpose", "LESSON").put("provider", "gemini").put("model", model);
    c.put("promptTokens", in)
        .put("completionTokens", out)
        .put("latencyMs", 10)
        .put("outcome", outcome);
    return c;
  }

  /** A SUCCEEDED lesson.completed whose usage is: a rate-limited unpriced call, then the OK one. */
  private ObjectNode result(UUID lesson) {
    ObjectNode event = course.succeeded(json, lesson);
    ArrayNode calls = ((ObjectNode) event.at("/payload/usage")).putArray("calls");
    calls.add(call(unpriced, "RATE_LIMITED", 0, 0));
    calls.add(call(priced, "OK", 1000, 2000));
    return event;
  }

  private RecordMetadata send(JsonNode event) {
    return kafka.produce(
        Topics.LESSON_COMPLETED, course.courseId().toString(), json.writeValueAsString(event));
  }

  private int calls(String model) {
    return jdbc.sql("SELECT count(*) FROM llm_calls WHERE model = :m")
        .param("m", model)
        .query(Integer.class)
        .single();
  }

  private HttpResponse<String> report(String token, String query) {
    return api.get("/admin/cost-report?" + query, token);
  }

  @Test
  void callsAreRecordedOncePerEventWithAnEstimatedCost() {
    UUID lesson = course.lessons().getFirst();
    ObjectNode first = result(lesson);
    kafka.awaitCommitted("ttl-api", send(first), TIMEOUT);
    // The same event again (a redelivery): no new rows.
    kafka.awaitCommitted("ttl-api", send(first), TIMEOUT);
    // A second result for the same lesson (a redelivered task): stale as a result, real as calls.
    kafka.awaitCommitted("ttl-api", send(result(lesson)), TIMEOUT);

    assertThat(calls(priced)).isEqualTo(2);
    assertThat(calls(unpriced)).isEqualTo(2);
    JsonNode row =
        json.readTree(
            jdbc.sql(
                    """
                    SELECT json_build_object('cost', est_cost_usd, 'job', job_id, 'course', course_id,
                                             'lesson', lesson_id, 'seq', seq)::text
                    FROM llm_calls WHERE model = :m ORDER BY id LIMIT 1
                    """)
                .param("m", priced)
                .query(String.class)
                .single());
    assertThat(row.get("cost").decimalValue()).isEqualByComparingTo("0.00325");
    assertThat(row.get("job").asString()).isEqualTo(course.jobId().toString());
    assertThat(row.get("course").asString()).isEqualTo(course.courseId().toString());
    assertThat(row.get("lesson").asString()).isEqualTo(lesson.toString());
    assertThat(row.get("seq").asInt()).isEqualTo(1);
    assertThat(
            jdbc.sql("SELECT count(*) FROM llm_calls WHERE model = :m AND est_cost_usd IS NULL")
                .param("m", unpriced)
                .query(Integer.class)
                .single())
        .isEqualTo(2);
  }

  @Test
  void callsForAnUnknownJobAreSkippedNotDeadLettered() {
    ObjectNode stray = result(course.lessons().get(1));
    stray.put("jobId", UUID.randomUUID().toString());
    RecordMetadata sent = send(stray);
    kafka.awaitCommitted("ttl-api", sent, TIMEOUT);
    assertThat(calls(priced)).isZero();
    // Applied (results match on course and revision), so its transaction committed: a foreign-key
    // failure on the calls would have rolled it back and dead-lettered the event.
    assertThat(
            jdbc.sql("SELECT status FROM lessons WHERE id = :id")
                .param("id", course.lessons().get(1))
                .query(String.class)
                .single())
        .isEqualTo("SUCCEEDED");
  }

  @Test
  void theCostReportSumsCallsPerModelCourseAndUserAndWhatDedupeSaved() {
    kafka.awaitCommitted("ttl-api", send(result(course.lessons().get(2))), TIMEOUT);
    kafka.awaitCommitted("ttl-api", send(result(course.lessons().get(3))), TIMEOUT);
    // Two other users join the course: two dedupe hits, each saving this job's generation.
    for (int i = 0; i < 2; i++) {
      String joiner = TestJwts.valid("auth0|joiner-" + UUID.randomUUID());
      HttpResponse<String> join =
          api.postCourse(joiner, UUID.randomUUID().toString(), topic(course.courseId()));
      assertThat(api.body(join).get("deduplicated").asBoolean()).isTrue();
    }

    String admin = TestJwts.withPermissions("auth0|admin-" + UUID.randomUUID(), "admin:reports");
    HttpResponse<String> response =
        report(admin, "from=" + start + "&to=" + Instant.now().plusSeconds(1) + "&top=100");
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    JsonNode r = api.body(response);
    assertThat(r.get("costBasis").asString()).startsWith("ESTIMATE").contains("not billing data");

    JsonNode model = find(r.get("byModel"), "model", priced);
    assertThat(model.get("calls").asLong()).isEqualTo(2);
    assertThat(model.get("promptTokens").asLong()).isEqualTo(2000);
    assertThat(model.get("completionTokens").asLong()).isEqualTo(4000);
    assertThat(model.get("estimatedCostUsd").decimalValue()).isEqualByComparingTo("0.0065");
    assertThat(model.get("unpricedCalls").asLong()).isZero();
    assertThat(find(r.get("byModel"), "model", unpriced).get("unpricedCalls").asLong())
        .isEqualTo(2);

    // The course's calls: the outline fixture's usage plus the four above.
    JsonNode expected =
        json.readTree(
            jdbc.sql(
                    """
                    SELECT json_build_object('calls', count(*),
                      'tokens', sum(prompt_tokens + completion_tokens),
                      'cost', coalesce(sum(est_cost_usd), 0))::text
                    FROM llm_calls WHERE course_id = :c
                    """)
                .param("c", course.courseId())
                .query(String.class)
                .single());
    assertThat(expected.get("calls").asLong()).isEqualTo(5);
    JsonNode courseRow = find(r.get("topCourses"), "courseId", course.courseId().toString());
    assertThat(courseRow.get("calls").asLong()).isEqualTo(expected.get("calls").asLong());
    assertThat(courseRow.get("tokens").asLong()).isEqualTo(expected.get("tokens").asLong());
    assertThat(courseRow.get("estimatedCostUsd").decimalValue())
        .isEqualByComparingTo(expected.get("cost").decimalValue());
    // The cost belongs to the user whose request generated the course, not to those who joined.
    UUID generator =
        jdbc.sql("SELECT requested_by FROM jobs WHERE id = :j")
            .param("j", course.jobId())
            .query(UUID.class)
            .single();
    assertThat(find(r.get("topUsers"), "userId", generator.toString()).get("tokens").asLong())
        .isEqualTo(expected.get("tokens").asLong());

    JsonNode dedupe = r.get("dedupe");
    assertThat(dedupe.get("deduplicated").asLong()).isGreaterThanOrEqualTo(2);
    assertThat(dedupe.get("generated").asLong()).isGreaterThanOrEqualTo(1);
    assertThat(dedupe.get("hitRate").asDouble()).isBetween(0.0, 1.0);
    assertThat(dedupe.get("tokensSaved").asLong())
        .isGreaterThanOrEqualTo(2 * expected.get("tokens").asLong());
    assertThat(dedupe.get("estimatedCostSavedUsd").decimalValue())
        .isGreaterThanOrEqualTo(new BigDecimal("0.013"));
  }

  @Test
  void theReportNeedsItsOwnPermissionAndValidatesItsRange() {
    assertThat(report(null, "").statusCode()).isEqualTo(401);
    assertThat(report(course.token(), "").statusCode()).isEqualTo(403);
    String dlqAdmin = TestJwts.withPermissions("auth0|dlq-" + UUID.randomUUID(), "admin:dlq");
    assertThat(report(dlqAdmin, "").statusCode()).isEqualTo(403);
    String admin = TestJwts.withPermissions("auth0|admin-" + UUID.randomUUID(), "admin:reports");
    assertThat(api.get("/admin/anything-else", admin).statusCode()).isEqualTo(403);
    assertThat(report(admin, "").statusCode()).isEqualTo(200);
    assertThat(report(admin, "from=yesterday").statusCode()).isEqualTo(400);
    assertThat(report(admin, "from=2026-12-01T00:00:00Z&to=2026-11-01T00:00:00Z").statusCode())
        .isEqualTo(400);
    assertThat(report(admin, "from=2024-01-01T00:00:00Z&to=2026-01-01T00:00:00Z").statusCode())
        .isEqualTo(400);
    assertThat(report(admin, "top=0").statusCode()).isEqualTo(400);
  }

  private String topic(UUID courseId) {
    return jdbc.sql("SELECT topic_display FROM courses WHERE id = :c")
        .param("c", courseId)
        .query(String.class)
        .single();
  }

  private static JsonNode find(JsonNode rows, String field, String value) {
    for (JsonNode row : rows) {
      if (value.equals(row.get(field).asString())) {
        return row;
      }
    }
    throw new AssertionError("no row with " + field + "=" + value + " in " + rows);
  }
}
