package io.github.sourav108.texttolearn.pdf;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sourav108.texttolearn.course.TopicNormalizer;
import io.github.sourav108.texttolearn.support.Api;
import io.github.sourav108.texttolearn.support.Await;
import io.github.sourav108.texttolearn.support.FakeWorker;
import io.github.sourav108.texttolearn.support.GeneratingCourse;
import io.github.sourav108.texttolearn.support.IntegrationTest;
import io.github.sourav108.texttolearn.support.KafkaTestClient;
import io.github.sourav108.texttolearn.support.TestJwts;
import java.net.http.HttpResponse;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@IntegrationTest
class LessonPdfIT {

  @Value("${local.server.port}")
  private int port;

  @Autowired private JsonMapper json;
  @Autowired private FakeWorker worker;
  @Autowired private KafkaTestClient kafka;
  @Autowired private JdbcClient jdbc;

  @Test
  void exportsAGeneratedLessonToItsEnrolledUsersOnly() {
    Api api = new Api(port, json);
    String alice = TestJwts.valid("auth0|pdf-alice-" + UUID.randomUUID());
    String bob = TestJwts.valid("auth0|pdf-bob-" + UUID.randomUUID());
    String topic = "PDF export " + UUID.randomUUID();
    worker.serve(TopicNormalizer.normalize(topic).norm());
    JsonNode created = api.body(api.postCourse(alice, UUID.randomUUID().toString(), topic));
    String path = "/courses/" + created.get("courseId").asString();
    Await.until(
        "course generated",
        () -> "READY".equals(api.body(api.get(path, alice)).get("status").asString()));
    JsonNode module = api.body(api.get(path, alice)).get("modules").get(1);
    JsonNode summary = module.get("lessons").get(0);
    String lessonId = summary.get("id").asString();

    HttpResponse<byte[]> response = api.getBytes("/lessons/" + lessonId + "/pdf", alice);

    assertThat(response.statusCode()).isEqualTo(200);
    assertThat(response.headers().firstValue("Content-Type")).hasValue("application/pdf");
    assertThat(response.headers().firstValue("Content-Disposition").orElseThrow())
        .startsWith("attachment;")
        .contains("filename=\"m2-l1-");
    assertThat(response.headers().firstValue("Cache-Control").orElseThrow()).contains("no-store");
    // Compared without whitespace: the layout wraps long titles (here at a UUID's hyphens).
    String text = new PdfText(response.body()).compact();
    assertThat(text).contains(compact(summary.get("title").asString()));
    assertThat(text).contains(compact("Module 2: " + module.get("title").asString()));

    // Not enrolled: as if the lesson did not exist.
    assertThat(api.getBytes("/lessons/" + lessonId + "/pdf", bob).statusCode()).isEqualTo(404);
    assertThat(api.getBytes("/lessons/" + UUID.randomUUID() + "/pdf", alice).statusCode())
        .isEqualTo(404);
  }

  @Test
  void aLessonWithoutContentIsAConflict() {
    Api api = new Api(port, json);
    GeneratingCourse course = GeneratingCourse.start(api, json, kafka, jdbc);
    HttpResponse<String> response =
        api.get("/lessons/" + course.lessons().get(0) + "/pdf", course.token());
    assertThat(response.statusCode()).isEqualTo(409);
    assertThat(api.body(response).get("status").asInt()).isEqualTo(409);
    assertThat(api.body(response).get("lessonStatus").asString()).isEqualTo("QUEUED");
  }

  private static String compact(String s) {
    return s.replaceAll("\\s+", "");
  }

  @Test
  void fileNamesAreAsciiSlugs() {
    var lesson =
        new io.github.sourav108.texttolearn.lesson.LessonView(
            UUID.randomUUID(),
            null,
            null,
            3,
            2,
            "Ça marche: C++ & Rust’s «borrow» checker!",
            "SUCCEEDED",
            1,
            null,
            null,
            null);
    assertThat(LessonPdfController.fileName(lesson))
        .isEqualTo("m3-l2-ca-marche-c-rust-s-borrow-checker.pdf");
  }
}
