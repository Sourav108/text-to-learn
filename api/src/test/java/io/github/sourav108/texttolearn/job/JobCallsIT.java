package io.github.sourav108.texttolearn.job;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sourav108.texttolearn.event.Topics;
import io.github.sourav108.texttolearn.support.Api;
import io.github.sourav108.texttolearn.support.GeneratingCourse;
import io.github.sourav108.texttolearn.support.IntegrationTest;
import io.github.sourav108.texttolearn.support.KafkaTestClient;
import io.github.sourav108.texttolearn.support.TestJwts;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/** {@code GET /jobs/{id}/calls}: the job's LLM calls and who served each lesson, for the UI. */
@IntegrationTest
class JobCallsIT {

  private static final Duration TIMEOUT = Duration.ofSeconds(20);

  @Value("${local.server.port}")
  private int port;

  @Autowired private JsonMapper json;
  @Autowired private JdbcClient jdbc;
  @Autowired private KafkaTestClient kafka;

  private Api api;
  private GeneratingCourse course;

  @BeforeEach
  void setUp() {
    api = new Api(port, json);
    course = GeneratingCourse.start(api, json, kafka, jdbc);
  }

  private ObjectNode call(String purpose, String provider, String model, String outcome) {
    ObjectNode c = json.createObjectNode();
    c.put("purpose", purpose).put("provider", provider).put("model", model);
    c.put("promptTokens", 100)
        .put("completionTokens", 200)
        .put("latencyMs", 30)
        .put("outcome", outcome);
    return c;
  }

  @Test
  void listsTheCallsInOrderAndWhoServedEachLesson() {
    UUID lesson = course.lessons().getFirst();
    // Gemini fails twice, then the task fails over to Groq, whose output needs one repair.
    ObjectNode event = course.succeeded(json, lesson);
    ArrayNode calls = ((ObjectNode) event.at("/payload/usage")).putArray("calls");
    calls.add(call("LESSON", "gemini", "gemini-x", "ERROR"));
    calls.add(call("LESSON", "gemini", "gemini-x", "RATE_LIMITED"));
    calls.add(call("LESSON", "groq", "openai/gpt-oss-120b", "INVALID_SCHEMA"));
    calls.add(call("REPAIR", "groq", "openai/gpt-oss-120b", "OK"));
    kafka.awaitCommitted(
        "ttl-api",
        kafka.produce(
            Topics.LESSON_COMPLETED, course.courseId().toString(), json.writeValueAsString(event)),
        TIMEOUT);

    var response = api.get("/jobs/" + course.jobId() + "/calls", course.token());
    assertThat(response.statusCode()).isEqualTo(200);
    JsonNode body = api.body(response);
    assertThat(body.get("jobId").asString()).isEqualTo(course.jobId().toString());

    // First the outline's call (from the course.outlined fixture), then the lesson's, in order.
    JsonNode all = body.get("calls");
    assertThat(all).hasSize(5);
    assertThat(all.get(0).get("purpose").asString()).isEqualTo("OUTLINE");
    assertThat(all.get(0).get("lessonId").isNull()).isTrue();
    JsonNode lessonCalls =
        json.createArrayNode().addAll(List.of(all.get(1), all.get(2), all.get(3), all.get(4)));
    for (int i = 0; i < 4; i++) {
      JsonNode c = lessonCalls.get(i);
      assertThat(c.get("eventId").asString()).isEqualTo(event.get("eventId").asString());
      assertThat(c.get("seq").asInt()).isEqualTo(i);
      assertThat(c.get("lessonId").asString()).isEqualTo(lesson.toString());
      assertThat(c.get("latencyMs").asInt()).isEqualTo(30);
      assertThat(c.get("promptTokens").asInt()).isEqualTo(100);
      assertThat(c.get("completionTokens").asInt()).isEqualTo(200);
      assertThat(c.hasNonNull("createdAt")).isTrue();
      assertThat(c.has("estCostUsd")).isFalse();
    }
    assertThat(lessonCalls.findValuesAsString("outcome"))
        .containsExactly("ERROR", "RATE_LIMITED", "INVALID_SCHEMA", "OK");
    assertThat(lessonCalls.findValuesAsString("provider"))
        .containsExactly("gemini", "gemini", "groq", "groq");
    assertThat(lessonCalls.get(3).get("purpose").asString()).isEqualTo("REPAIR");

    JsonNode served = body.get("servedBy");
    assertThat(served).hasSize(1);
    assertThat(served.get(0).get("lessonId").asString()).isEqualTo(lesson.toString());
    assertThat(served.get(0).get("provider").asString()).isEqualTo("groq");
    assertThat(served.get(0).get("model").asString()).isEqualTo("openai/gpt-oss-120b");
  }

  @Test
  void beforeAnyLessonFinishesThereIsOnlyTheOutlineCallAndNoServedLesson() {
    JsonNode body = api.body(api.get("/jobs/" + course.jobId() + "/calls", course.token()));
    assertThat(body.get("calls")).hasSize(1);
    assertThat(body.at("/calls/0/purpose").asString()).isEqualTo("OUTLINE");
    assertThat(body.get("servedBy")).isEmpty();
  }

  @Test
  void onlyThoseWhoCanSeeTheJobCanSeeItsCalls() {
    String stranger = TestJwts.valid("auth0|stranger-" + UUID.randomUUID());
    assertThat(api.get("/jobs/" + course.jobId() + "/calls", stranger).statusCode()).isEqualTo(404);
    assertThat(api.get("/jobs/" + UUID.randomUUID() + "/calls", course.token()).statusCode())
        .isEqualTo(404);
    assertThat(api.get("/jobs/" + course.jobId() + "/calls", null).statusCode()).isEqualTo(401);
  }
}
