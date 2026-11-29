package io.github.sourav108.texttolearn.lesson;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sourav108.texttolearn.support.Api;
import io.github.sourav108.texttolearn.support.IntegrationTest;
import io.github.sourav108.texttolearn.support.TestJwts;
import java.net.http.HttpResponse;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@IntegrationTest
class LessonApiIT {

  @Value("${local.server.port}")
  private int port;

  @Autowired private JsonMapper json;

  private Api api;
  private String alice;
  private String bob;
  private String topic;

  @BeforeEach
  void setUp() {
    api = new Api(port, json);
    alice = TestJwts.valid("auth0|alice-" + UUID.randomUUID());
    bob = TestJwts.valid("auth0|bob-" + UUID.randomUUID());
    topic = "Lesson content " + UUID.randomUUID();
  }

  /** Creates a course as alice and returns it as GET /courses/{id} serves it. */
  private JsonNode createCourse() {
    JsonNode created = api.body(api.postCourse(alice, UUID.randomUUID().toString(), topic));
    return api.body(api.get("/courses/" + created.get("courseId").asString(), alice));
  }

  @Test
  void servesEveryLessonOfACourseWithItsContent() {
    JsonNode course = createCourse();
    assertThat(course.get("status").asString()).isEqualTo("READY");

    int served = 0;
    for (JsonNode module : course.get("modules")) {
      for (JsonNode summary : module.get("lessons")) {
        HttpResponse<String> response = api.get("/lessons/" + summary.get("id").asString(), alice);
        assertThat(response.statusCode()).isEqualTo(200);
        JsonNode lesson = api.body(response);
        assertThat(lesson.get("id")).isEqualTo(summary.get("id"));
        assertThat(lesson.get("courseId")).isEqualTo(course.get("id"));
        assertThat(lesson.get("moduleId")).isEqualTo(module.get("id"));
        assertThat(lesson.get("modulePosition")).isEqualTo(module.get("position"));
        assertThat(lesson.get("position")).isEqualTo(summary.get("position"));
        assertThat(lesson.get("title")).isEqualTo(summary.get("title"));
        assertThat(lesson.get("status").asString()).isEqualTo("SUCCEEDED");
        assertThat(lesson.get("contentSchemaVersion").asInt()).isEqualTo(1);
        assertThat(lesson.at("/content/title")).isEqualTo(summary.get("title"));
        assertThat(lesson.at("/content/blocks").size()).isPositive();
        assertThat(lesson.at("/content/mcqs").size()).isGreaterThanOrEqualTo(3);
        served++;
      }
    }
    assertThat(served).isEqualTo(9);
  }

  @Test
  void onlyEnrolledUsersCanReadALesson() {
    JsonNode course = createCourse();
    String lessonPath = "/lessons/" + course.at("/modules/0/lessons/0/id").asString();

    assertThat(api.get(lessonPath, bob).statusCode()).isEqualTo(404);

    // Joining the shared course (dedupe) enrols bob, so the lesson becomes visible.
    api.postCourse(bob, UUID.randomUUID().toString(), topic);
    assertThat(api.get(lessonPath, bob).statusCode()).isEqualTo(200);
  }

  @Test
  void unknownMalformedAndAnonymousRequestsAreRejected() {
    assertThat(api.get("/lessons/" + UUID.randomUUID(), alice).statusCode()).isEqualTo(404);
    assertThat(api.get("/lessons/not-a-uuid", alice).statusCode()).isEqualTo(400);
    assertThat(api.get("/lessons/" + UUID.randomUUID(), null).statusCode()).isEqualTo(401);
    assertThat(api.get("/lessons/" + UUID.randomUUID(), TestJwts.expired("auth0|x")).statusCode())
        .isEqualTo(401);
  }
}
