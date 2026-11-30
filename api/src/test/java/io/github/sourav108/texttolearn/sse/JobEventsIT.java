package io.github.sourav108.texttolearn.sse;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sourav108.texttolearn.course.TopicNormalizer;
import io.github.sourav108.texttolearn.support.Api;
import io.github.sourav108.texttolearn.support.Await;
import io.github.sourav108.texttolearn.support.FakeWorker;
import io.github.sourav108.texttolearn.support.IntegrationTest;
import io.github.sourav108.texttolearn.support.SseClient;
import io.github.sourav108.texttolearn.support.SseClient.Event;
import io.github.sourav108.texttolearn.support.TestJwts;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * GET /jobs/{id}/events with the fake worker generating the course. Lesson results are held back
 * and released by the test, so it controls exactly what the stream sees and when.
 */
@IntegrationTest
class JobEventsIT {

  /** The fake worker's course: 3 modules × 3 lessons. */
  private static final int LESSONS = 9;

  @Value("${local.server.port}")
  private int port;

  @Autowired private JsonMapper json;
  @Autowired private FakeWorker worker;
  @Autowired private JobStreams streams;

  private Api api;
  private String alice;
  private String topic;
  private String norm;

  @BeforeEach
  void setUp() {
    api = new Api(port, json);
    alice = TestJwts.valid("auth0|alice-" + UUID.randomUUID());
    topic = "Streaming " + UUID.randomUUID();
    norm = TopicNormalizer.normalize(topic).norm();
    worker.serve(norm);
    worker.hold(norm);
  }

  /** POST /courses and wait until every lesson's result is waiting in the fake worker. */
  private String requestAndAwaitHeldLessons() {
    JsonNode body = api.body(api.postCourse(alice, UUID.randomUUID().toString(), topic));
    Await.until("lesson results held", () -> worker.heldCount(norm) == LESSONS);
    return body.get("jobId").asString();
  }

  private SseClient connect(String jobId) {
    SseClient client = SseClient.connect(port, "/jobs/" + jobId + "/events", alice);
    assertThat(client.status()).isEqualTo(200);
    return client;
  }

  @Test
  void streamsASnapshotThenEachLessonThenTheFinalStatusAndCloses() {
    String jobId = requestAndAwaitHeldLessons();
    try (SseClient stream = connect(jobId)) {
      assertThat(stream.header("Content-Type")).startsWith("text/event-stream");
      assertThat(stream.header("Cache-Control")).isEqualTo("no-cache");
      assertThat(stream.header("X-Accel-Buffering")).isEqualTo("no");

      Event first = stream.next();
      assertThat(first.name()).isEqualTo("snapshot");
      assertThat(first.retry()).isEqualTo(3000);
      assertThat(first.id()).isNotBlank();
      JsonNode snapshot = first.json(json);
      assertThat(snapshot.at("/job/id").asString()).isEqualTo(jobId);
      assertThat(snapshot.at("/job/status").asString()).isEqualTo("GENERATING");
      assertThat(snapshot.at("/job/totalLessons").asInt()).isEqualTo(LESSONS);
      assertThat(snapshot.get("lessons")).hasSize(LESSONS);
      for (JsonNode lesson : snapshot.get("lessons")) {
        assertThat(lesson.get("status").asString()).isEqualTo("QUEUED");
        assertThat(lesson.get("title").asString()).startsWith("Lesson ");
      }

      worker.release(norm, LESSONS);
      Set<String> completed = new HashSet<>();
      List<String> ids = new ArrayList<>(List.of(first.id()));
      for (int i = 1; i <= LESSONS; i++) {
        Event e = stream.next();
        ids.add(e.id());
        assertThat(e.name()).isEqualTo("lesson.completed");
        JsonNode delta = e.json(json);
        assertThat(delta.get("status").asString()).isEqualTo("SUCCEEDED");
        assertThat(delta.get("doneLessons").asInt()).isEqualTo(i);
        assertThat(delta.get("failedLessons").asInt()).isZero();
        assertThat(delta.get("totalLessons").asInt()).isEqualTo(LESSONS);
        completed.add(delta.get("lessonId").asString());
      }
      assertThat(completed).hasSize(LESSONS);

      Event status = stream.next();
      assertThat(status.name()).isEqualTo("job.status");
      assertThat(status.json(json).at("/job/status").asString()).isEqualTo("COMPLETED");
      assertThat(status.json(json).get("lessons"))
          .allSatisfy(l -> assertThat(l.get("status").asString()).isEqualTo("SUCCEEDED"));
      Event finished = stream.next();
      assertThat(finished.name()).isEqualTo("job.finished");
      assertThat(finished.json(json).get("status").asString()).isEqualTo("COMPLETED");
      ids.add(status.id());
      ids.add(finished.id());
      assertThat(ids).doesNotHaveDuplicates();
      assertThat(stream.awaitEnd()).isEmpty();
    }
    Await.until("stream released", () -> streams.openCount() == 0);
  }

  @Test
  void aReconnectGetsTheCurrentStateFromTheSnapshotWithoutReplay() {
    String jobId = requestAndAwaitHeldLessons();
    try (SseClient stream = connect(jobId)) {
      assertThat(stream.next().name()).isEqualTo("snapshot");
      worker.release(norm, 4);
      for (int i = 0; i < 4; i++) {
        assertThat(stream.next().name()).isEqualTo("lesson.completed");
      }
    }

    // A new connection: the 4 finished lessons are in its snapshot, not replayed as deltas.
    try (SseClient stream = connect(jobId)) {
      JsonNode snapshot = stream.next().json(json);
      assertThat(snapshot.at("/job/doneLessons").asInt()).isEqualTo(4);
      assertThat(snapshot.get("lessons").valueStream().map(l -> l.get("status").asString()))
          .containsOnly("SUCCEEDED", "QUEUED")
          .filteredOn("SUCCEEDED"::equals)
          .hasSize(4);
      worker.release(norm, LESSONS);
      for (int i = 5; i <= LESSONS; i++) {
        Event e = stream.next();
        assertThat(e.name()).isEqualTo("lesson.completed");
        assertThat(e.json(json).get("doneLessons").asInt()).isEqualTo(i);
      }
      assertThat(stream.next().name()).isEqualTo("job.status");
      assertThat(stream.next().name()).isEqualTo("job.finished");
      stream.awaitEnd();
    }

    // After the end: the terminal snapshot and job.finished, then the server closes at once.
    try (SseClient stream = connect(jobId)) {
      Event snapshot = stream.next();
      assertThat(snapshot.name()).isEqualTo("snapshot");
      assertThat(snapshot.json(json).at("/job/status").asString()).isEqualTo("COMPLETED");
      assertThat(snapshot.json(json).at("/job/doneLessons").asInt()).isEqualTo(LESSONS);
      assertThat(stream.next().name()).isEqualTo("job.finished");
      assertThat(stream.awaitEnd()).isEmpty();
    }
  }

  @Test
  void followsTheOutlineStepAndReportsFailedLessonsAndPartial() {
    worker.failLessons(norm, "1.1", "3.3");
    JsonNode body = api.body(api.postCourse(alice, UUID.randomUUID().toString(), topic));
    String jobId = body.get("jobId").asString();
    try (SseClient stream = connect(jobId)) {
      // Connected early: the first snapshot may come before the outline; the lessons then
      // arrive with a job.status snapshot once the job is GENERATING.
      JsonNode state = stream.next().json(json);
      while (state.get("lessons").isEmpty()) {
        Event e = stream.next();
        assertThat(e.name()).isIn("job.status", "snapshot");
        state = e.json(json);
      }
      assertThat(state.at("/job/status").asString()).isEqualTo("GENERATING");
      assertThat(state.get("lessons")).hasSize(LESSONS);

      Await.until("lesson results held", () -> worker.heldCount(norm) == LESSONS);
      worker.release(norm, LESSONS);
      int failed = 0;
      int succeeded = 0;
      for (int i = 0; i < LESSONS; i++) {
        Event e = stream.next();
        if (e.name().equals("lesson.failed")) {
          failed++;
          assertThat(e.json(json).get("status").asString()).isEqualTo("FAILED");
        } else {
          assertThat(e.name()).isEqualTo("lesson.completed");
          succeeded++;
        }
      }
      assertThat(failed).isEqualTo(2);
      assertThat(succeeded).isEqualTo(7);
      Event status = stream.next();
      assertThat(status.name()).isEqualTo("job.status");
      assertThat(status.json(json).at("/job/status").asString()).isEqualTo("PARTIAL");
      assertThat(status.json(json).at("/job/failedLessons").asInt()).isEqualTo(2);
      assertThat(status.json(json).at("/job/error").asString()).isEqualTo("2 of 9 lessons failed");
      assertThat(stream.next().json(json).get("status").asString()).isEqualTo("PARTIAL");
      stream.awaitEnd();
    }
  }

  @Test
  void allLessonsFailedEndsTheStreamWithFailedAndNoDuplicates() {
    worker.failAllLessons(norm);
    String jobId = requestAndAwaitHeldLessons();
    // Three failures land before the client connects: the snapshot must carry them, and the
    // stream must not send them again.
    worker.release(norm, 3);
    Await.until(
        "3 failures counted",
        () -> api.body(api.get("/jobs/" + jobId, alice)).get("failedLessons").asInt() == 3);

    try (SseClient stream = connect(jobId)) {
      JsonNode snapshot = stream.next().json(json);
      assertThat(snapshot.at("/job/status").asString()).isEqualTo("GENERATING");
      assertThat(snapshot.at("/job/failedLessons").asInt()).isEqualTo(3);
      Set<String> failedInSnapshot = new HashSet<>();
      for (JsonNode lesson : snapshot.get("lessons")) {
        if (lesson.get("status").asString().equals("FAILED")) {
          failedInSnapshot.add(lesson.get("id").asString());
        }
      }
      assertThat(failedInSnapshot).hasSize(3);

      worker.release(norm, LESSONS);
      Set<String> deltas = new HashSet<>();
      for (int failed = 4; failed <= LESSONS; failed++) {
        Event e = stream.next();
        assertThat(e.name()).isEqualTo("lesson.failed");
        JsonNode delta = e.json(json);
        assertThat(delta.get("status").asString()).isEqualTo("FAILED");
        assertThat(delta.get("failedLessons").asInt()).isEqualTo(failed);
        assertThat(delta.get("doneLessons").asInt()).isZero();
        String lessonId = delta.get("lessonId").asString();
        assertThat(failedInSnapshot).as("already in the snapshot").doesNotContain(lessonId);
        assertThat(deltas.add(lessonId)).as("sent twice: %s", lessonId).isTrue();
      }

      Event status = stream.next();
      assertThat(status.name()).isEqualTo("job.status");
      JsonNode finalState = status.json(json);
      assertThat(finalState.at("/job/status").asString()).isEqualTo("FAILED");
      assertThat(finalState.at("/job/failedLessons").asInt()).isEqualTo(LESSONS);
      assertThat(finalState.at("/job/error").asString()).isEqualTo("all 9 lessons failed");
      assertThat(finalState.get("lessons"))
          .allSatisfy(l -> assertThat(l.get("status").asString()).isEqualTo("FAILED"));
      Event finished = stream.next();
      assertThat(finished.name()).isEqualTo("job.finished");
      assertThat(finished.json(json).get("status").asString()).isEqualTo("FAILED");
      assertThat(stream.awaitEnd()).as("events after job.finished").isEmpty();
    }
    Await.until("stream released", () -> streams.openCount() == 0);
  }

  @Test
  void duplicateResultsProduceNoDuplicateEvents() {
    worker.duplicateResults(norm);
    JsonNode body = api.body(api.postCourse(alice, UUID.randomUUID().toString(), topic));
    Await.until("lesson results held", () -> worker.heldCount(norm) == 2 * LESSONS);
    try (SseClient stream = connect(body.get("jobId").asString())) {
      assertThat(stream.next().name()).isEqualTo("snapshot");
      worker.release(norm, 2 * LESSONS);
      Set<String> lessons = new HashSet<>();
      for (int i = 1; i <= LESSONS; i++) {
        Event e = stream.next();
        assertThat(e.name()).isEqualTo("lesson.completed");
        assertThat(lessons.add(e.json(json).get("lessonId").asString())).isTrue();
        assertThat(e.json(json).get("doneLessons").asInt()).isEqualTo(i);
      }
      assertThat(stream.next().name()).isEqualTo("job.status");
      assertThat(stream.next().name()).isEqualTo("job.finished");
      assertThat(stream.awaitEnd()).isEmpty();
    }
  }

  @Test
  void anIdleStreamGetsKeepAliveComments() {
    String jobId = requestAndAwaitHeldLessons();
    try (SseClient stream = connect(jobId)) {
      assertThat(stream.next().name()).isEqualTo("snapshot");
      // Tests set ttl.sse.keep-alive to 0.5s; production uses 15s.
      Event ping = stream.nextIncludingComments(Duration.ofSeconds(5));
      assertThat(ping.name()).isEqualTo("comment");
      assertThat(ping.data()).isEqualTo(" ping");
      assertThat(stream.nextIncludingComments(Duration.ofSeconds(5)).data()).isEqualTo(" ping");
    }
    worker.release(norm, LESSONS);
  }

  @Test
  void onlyUsersWhoCanSeeTheJobCanStreamIt() {
    String jobId = requestAndAwaitHeldLessons();
    String carol = TestJwts.valid("auth0|carol-" + UUID.randomUUID());
    assertThat(api.get("/jobs/" + jobId + "/events", carol).statusCode()).isEqualTo(404);
    assertThat(api.get("/jobs/" + UUID.randomUUID() + "/events", alice).statusCode())
        .isEqualTo(404);
    assertThat(api.get("/jobs/" + jobId + "/events", null).statusCode()).isEqualTo(401);
    assertThat(api.get("/jobs/not-a-uuid/events", alice).statusCode()).isEqualTo(400);

    // Bob joins the shared course and may follow its job.
    String bob = TestJwts.valid("auth0|bob-" + UUID.randomUUID());
    api.postCourse(bob, UUID.randomUUID().toString(), topic);
    try (SseClient stream = SseClient.connect(port, "/jobs/" + jobId + "/events", bob)) {
      assertThat(stream.status()).isEqualTo(200);
      assertThat(stream.next().name()).isEqualTo("snapshot");
    }
    worker.release(norm, LESSONS);
  }
}
