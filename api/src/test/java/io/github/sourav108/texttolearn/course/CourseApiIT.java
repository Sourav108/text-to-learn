package io.github.sourav108.texttolearn.course;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sourav108.texttolearn.support.Api;
import io.github.sourav108.texttolearn.support.Await;
import io.github.sourav108.texttolearn.support.FakeWorker;
import io.github.sourav108.texttolearn.support.IntegrationTest;
import io.github.sourav108.texttolearn.support.TestJwts;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** POST /courses and the course it creates, with the fake worker answering Kafka. */
@IntegrationTest
class CourseApiIT {

  @Value("${local.server.port}")
  private int port;

  @Autowired private JsonMapper json;
  @Autowired private JdbcClient jdbc;
  @Autowired private FakeWorker worker;

  private Api api;
  private String alice;
  private String bob;
  private String carol;

  /** Unique per test so tests never dedupe against each other in the shared database. */
  private String topic;

  @BeforeEach
  void setUp() {
    api = new Api(port, json);
    alice = TestJwts.valid("auth0|alice-" + UUID.randomUUID());
    bob = TestJwts.valid("auth0|bob-" + UUID.randomUUID());
    carol = TestJwts.valid("auth0|carol-" + UUID.randomUUID());
    topic = "Kafka consumer groups " + UUID.randomUUID();
    worker.serve(norm(topic));
  }

  private static String key() {
    return UUID.randomUUID().toString();
  }

  private String norm(String t) {
    return TopicNormalizer.normalize(t).norm();
  }

  /** Polls GET /jobs/{id} until the job has {@code status}; returns the job. */
  private JsonNode awaitJob(String jobId, String token, String status) {
    Await.until(
        "job " + jobId + " " + status,
        () -> status.equals(api.body(api.get("/jobs/" + jobId, token)).get("status").asString()));
    return api.body(api.get("/jobs/" + jobId, token));
  }

  @Test
  void createsACourseThroughTheWorkersAndServesIt() {
    HttpResponse<String> response = api.postCourse(alice, key(), topic);

    assertThat(response.statusCode()).isEqualTo(202);
    JsonNode body = api.body(response);
    String jobId = body.get("jobId").asString();
    String courseId = body.get("courseId").asString();
    assertThat(body.get("deduplicated").asBoolean()).isFalse();
    assertThat(response.headers().firstValue("Location")).hasValue("/jobs/" + jobId);
    assertThat(api.body(api.get("/courses/" + courseId, alice)).get("currentJobId").asString())
        .isEqualTo(jobId);

    JsonNode job = awaitJob(jobId, alice, "COMPLETED");
    assertThat(job.get("error").isNull()).isTrue();
    assertThat(job.get("failedLessons").asInt()).isZero();
    assertThat(job.get("kind").asString()).isEqualTo("COURSE");
    assertThat(job.get("courseId").asString()).isEqualTo(courseId);
    assertThat(job.get("totalLessons").asInt()).isEqualTo(9);
    assertThat(job.get("doneLessons").asInt()).isEqualTo(9);
    assertThat(job.get("startedAt").isNull()).isFalse();
    assertThat(job.get("finishedAt").isNull()).isFalse();

    HttpResponse<String> courseResponse = api.get("/courses/" + courseId, alice);
    assertThat(courseResponse.statusCode()).isEqualTo(200);
    JsonNode course = api.body(courseResponse);
    assertThat(course.get("status").asString()).isEqualTo("READY");
    assertThat(course.get("topic").asString()).isEqualTo(topic);
    assertThat(course.get("title").asString()).startsWith("Introduction to");
    assertThat(course.get("modules")).hasSize(3);
    for (int m = 0; m < 3; m++) {
      JsonNode module = course.get("modules").get(m);
      assertThat(module.get("position").asInt()).isEqualTo(m + 1);
      assertThat(module.get("objectives")).isNotEmpty();
      assertThat(module.get("lessons")).hasSize(3);
      for (int l = 0; l < 3; l++) {
        JsonNode lesson = module.get("lessons").get(l);
        assertThat(lesson.get("position").asInt()).isEqualTo(l + 1);
        assertThat(lesson.get("status").asString()).isEqualTo("SUCCEEDED");
        assertThat(lesson.has("content")).as("content is served per lesson").isFalse();
      }
    }

    Integer stored =
        jdbc.sql(
                "SELECT count(*) FROM lessons WHERE course_id = :id AND content IS NOT NULL"
                    + " AND content ->> 'title' IS NOT NULL")
            .param("id", UUID.fromString(courseId))
            .query(Integer.class)
            .single();
    assertThat(stored).isEqualTo(9);
  }

  @Test
  void replayWithTheSameKeyReturnsTheOriginalResponseWithoutNewWork() {
    String key = key();
    JsonNode first = api.body(api.postCourse(alice, key, topic));
    HttpResponse<String> second = api.postCourse(alice, key, topic);

    assertThat(second.statusCode()).isEqualTo(202);
    assertThat(api.body(second)).isEqualTo(first);
    awaitJob(first.get("jobId").asString(), alice, "COMPLETED");
    assertThat(worker.outlineCalls(norm(topic))).isEqualTo(1);
    assertThat(countJobs(first.get("courseId").asString())).isEqualTo(1);
  }

  @Test
  void reusingAKeyWithADifferentBodyIsRejected() {
    String key = key();
    api.postCourse(alice, key, topic);

    HttpResponse<String> reuse = api.postCourse(alice, key, topic + " but different");

    assertThat(reuse.statusCode()).isEqualTo(422);
    assertThat(api.body(reuse).get("detail").asString()).contains("Idempotency-Key");
  }

  @Test
  void keysAreScopedPerUser() {
    String key = key();
    JsonNode a = api.body(api.postCourse(alice, key, topic));
    HttpResponse<String> b = api.postCourse(bob, key, "Something else " + UUID.randomUUID());

    assertThat(b.statusCode()).isEqualTo(202);
    assertThat(api.body(b).get("courseId")).isNotEqualTo(a.get("courseId"));
  }

  @Test
  void rejectsBadInput() {
    assertThat(api.postCourse(alice, null, topic).statusCode()).isEqualTo(400);
    assertThat(api.postCourse(alice, "has space", topic).statusCode()).isEqualTo(400);
    assertThat(api.postCourse(alice, "x".repeat(256), topic).statusCode()).isEqualTo(400);
    assertThat(api.postCourse(alice, key(), "   ").statusCode()).isEqualTo(400);
    assertThat(api.postCourse(alice, key(), "?!...").statusCode()).isEqualTo(400);
    assertThat(api.postCourse(alice, key(), "x".repeat(201)).statusCode()).isEqualTo(400);
    assertThat(api.postRaw("/courses", alice, key(), "{}").statusCode()).isEqualTo(400);
    assertThat(api.postRaw("/courses", alice, key(), "not json").statusCode()).isEqualTo(400);

    HttpResponse<String> problem = api.postCourse(alice, null, topic);
    assertThat(problem.headers().firstValue("Content-Type"))
        .hasValueSatisfying(ct -> assertThat(ct).startsWith("application/problem+json"));
  }

  @Test
  void aSecondUserWithAnEquivalentTopicJoinsTheSharedCourse() {
    JsonNode a = api.body(api.postCourse(alice, key(), topic));
    String variant = "  " + topic.toUpperCase(java.util.Locale.ROOT) + "!! ";

    HttpResponse<String> response = api.postCourse(bob, key(), variant);

    assertThat(response.statusCode()).isEqualTo(202);
    JsonNode b = api.body(response);
    assertThat(b.get("deduplicated").asBoolean()).isTrue();
    assertThat(b.get("courseId")).isEqualTo(a.get("courseId"));
    assertThat(b.get("jobId")).isEqualTo(a.get("jobId"));
    awaitJob(b.get("jobId").asString(), bob, "COMPLETED");
    assertThat(worker.outlineCalls(norm(topic))).isEqualTo(1);

    String courseId = b.get("courseId").asString();
    assertThat(api.get("/courses/" + courseId, bob).statusCode()).isEqualTo(200);
    assertThat(api.get("/jobs/" + b.get("jobId").asString(), bob).statusCode()).isEqualTo(200);
    assertThat(enrollmentFlags(courseId)).containsExactlyInAnyOrder(false, true);
  }

  @Test
  void theSameUserWithANewKeyForTheSameTopicGetsTheSameCourse() {
    JsonNode first = api.body(api.postCourse(alice, key(), topic));
    JsonNode second = api.body(api.postCourse(alice, key(), topic));

    assertThat(second.get("courseId")).isEqualTo(first.get("courseId"));
    assertThat(second.get("deduplicated").asBoolean()).isTrue();
    assertThat(enrollmentFlags(first.get("courseId").asString())).containsExactly(false);
  }

  @Test
  void listsTheCallersCoursesNewestFirstWithLessonCounts() {
    assertThat(api.body(api.get("/courses", carol))).isEmpty();
    assertThat(api.get("/courses", null).statusCode()).isEqualTo(401);

    String otherTopic = "Raft leader election " + UUID.randomUUID();
    worker.serve(norm(otherTopic));
    JsonNode first = api.body(api.postCourse(alice, key(), topic));
    awaitJob(first.get("jobId").asString(), alice, "COMPLETED");
    JsonNode second = api.body(api.postCourse(alice, key(), otherTopic));
    // bob joins alice's first course only.
    api.postCourse(bob, key(), topic);

    JsonNode list = api.body(api.get("/courses", alice));
    assertThat(list).hasSize(2);
    assertThat(list.get(0).get("id")).isEqualTo(second.get("courseId"));
    assertThat(list.get(0).get("currentJobId")).isEqualTo(second.get("jobId"));
    assertThat(list.get(0).get("topic").asString()).isEqualTo(otherTopic);
    JsonNode done = list.get(1);
    assertThat(done.get("id")).isEqualTo(first.get("courseId"));
    assertThat(done.get("status").asString()).isEqualTo("READY");
    assertThat(done.get("title").asString()).startsWith("Introduction to");
    assertThat(done.get("totalLessons").asInt()).isEqualTo(9);
    assertThat(done.get("succeededLessons").asInt()).isEqualTo(9);
    assertThat(done.get("failedLessons").asInt()).isZero();
    assertThat(done.hasNonNull("enrolledAt")).isTrue();
    assertThat(done.has("modules")).isFalse();

    JsonNode bobs = api.body(api.get("/courses", bob));
    assertThat(bobs).hasSize(1);
    assertThat(bobs.get(0).get("id")).isEqualTo(first.get("courseId"));
  }

  @Test
  void usersWhoAreNotEnrolledCannotSeeCoursesOrJobs() {
    JsonNode a = api.body(api.postCourse(alice, key(), topic));

    assertThat(api.get("/courses/" + a.get("courseId").asString(), carol).statusCode())
        .isEqualTo(404);
    assertThat(api.get("/jobs/" + a.get("jobId").asString(), carol).statusCode()).isEqualTo(404);
    assertThat(api.get("/courses/" + UUID.randomUUID(), alice).statusCode()).isEqualTo(404);
    assertThat(api.get("/jobs/not-a-uuid", alice).statusCode()).isEqualTo(400);
  }

  @Test
  void aFailedGenerationIsRecordedAndTheNextRequestRetriesIt() {
    worker.failNextOutline(norm(topic));

    JsonNode failed = api.body(api.postCourse(alice, key(), topic));
    String courseId = failed.get("courseId").asString();
    JsonNode failedJob = awaitJob(failed.get("jobId").asString(), alice, "FAILED");
    assertThat(failedJob.get("error").asString()).isEqualTo("PROVIDER_ERROR: injected failure");
    JsonNode failedCourse = api.body(api.get("/courses/" + courseId, alice));
    assertThat(failedCourse.get("status").asString()).isEqualTo("FAILED");
    assertThat(failedCourse.get("modules")).isEmpty();

    JsonNode retry = api.body(api.postCourse(bob, key(), topic));

    assertThat(retry.get("deduplicated").asBoolean()).isFalse();
    assertThat(retry.get("courseId").asString()).isEqualTo(courseId);
    assertThat(retry.get("jobId")).isNotEqualTo(failed.get("jobId"));
    awaitJob(retry.get("jobId").asString(), bob, "COMPLETED");
    assertThat(api.body(api.get("/courses/" + courseId, alice)).get("status").asString())
        .isEqualTo("READY");
    assertThat(worker.outlineCalls(norm(topic))).isEqualTo(2);
  }

  @Test
  void retryingAFailedCourseRepointsEveryEnrolleeAtTheNewJob() {
    // Alice's generation will fail; Carol joins while it is still in flight.
    worker.failNextOutline(norm(topic));
    JsonNode aliceResult = api.body(api.postCourse(alice, key(), topic));
    JsonNode carolResult = api.body(api.postCourse(carol, key(), topic));
    UUID courseId = UUID.fromString(aliceResult.get("courseId").asString());
    String failedJob = aliceResult.get("jobId").asString();
    assertThat(carolResult.get("deduplicated").asBoolean()).isTrue();
    assertThat(carolResult.get("jobId").asString()).isEqualTo(failedJob);
    awaitJob(failedJob, carol, "FAILED");

    // Bob's request retries the FAILED course with a new job.
    JsonNode retry = api.body(api.postCourse(bob, key(), topic));
    String newJob = retry.get("jobId").asString();
    assertThat(newJob).isNotEqualTo(failedJob);
    awaitJob(newJob, bob, "COMPLETED");

    for (String token : List.of(alice, bob, carol)) {
      JsonNode course = api.body(api.get("/courses/" + courseId, token));
      assertThat(course.get("currentJobId").asString()).isEqualTo(newJob);
      assertThat(course.get("status").asString()).isEqualTo("READY");
    }
    assertThat(
            jdbc.sql("SELECT via_job_id FROM enrollments WHERE course_id = :id")
                .param("id", courseId)
                .query(UUID.class)
                .list())
        .hasSize(3)
        .containsOnly(UUID.fromString(newJob));
    // Repointing changes which job is followed, not how each user enrolled.
    assertThat(enrollmentFlags(courseId.toString())).containsExactlyInAnyOrder(false, true, false);
  }

  @Test
  void concurrentRequestsForOneTopicGenerateExactlyOnce() throws Exception {
    int users = 8;
    List<String> tokens = new ArrayList<>();
    for (int i = 0; i < users; i++) {
      tokens.add(TestJwts.valid("auth0|concurrent-" + i + "-" + UUID.randomUUID()));
    }

    List<HttpResponse<String>> responses =
        runConcurrently(users, i -> api.postCourse(tokens.get(i), key(), topic));

    Set<String> courseIds = new HashSet<>();
    int started = 0;
    for (HttpResponse<String> r : responses) {
      assertThat(r.statusCode()).isEqualTo(202);
      JsonNode body = api.body(r);
      courseIds.add(body.get("courseId").asString());
      if (!body.get("deduplicated").asBoolean()) {
        started++;
      }
    }
    assertThat(courseIds).hasSize(1);
    assertThat(started).isEqualTo(1);
    String courseId = courseIds.iterator().next();
    Await.until(
        "course READY",
        () ->
            "READY"
                .equals(
                    jdbc.sql("SELECT status FROM courses WHERE id = :id")
                        .param("id", UUID.fromString(courseId))
                        .query(String.class)
                        .single()));
    assertThat(worker.outlineCalls(norm(topic))).isEqualTo(1);
    assertThat(countJobs(courseId)).isEqualTo(1);
    assertThat(enrollmentFlags(courseId)).hasSize(users);
  }

  @Test
  void concurrentReplaysOfOneKeyCreateOneJob() throws Exception {
    String key = key();

    List<HttpResponse<String>> responses =
        runConcurrently(6, i -> api.postCourse(alice, key, topic));

    Set<JsonNode> bodies = new HashSet<>();
    for (HttpResponse<String> r : responses) {
      assertThat(r.statusCode()).isEqualTo(202);
      bodies.add(api.body(r));
    }
    assertThat(bodies).hasSize(1);
    assertThat(countJobs(bodies.iterator().next().get("courseId").asString())).isEqualTo(1);
  }

  private interface Call {
    HttpResponse<String> run(int i);
  }

  private static List<HttpResponse<String>> runConcurrently(int n, Call call) throws Exception {
    CountDownLatch start = new CountDownLatch(1);
    try (ExecutorService pool = Executors.newFixedThreadPool(n)) {
      List<Future<HttpResponse<String>>> futures = new ArrayList<>();
      for (int i = 0; i < n; i++) {
        int index = i;
        futures.add(
            pool.submit(() -> {
              start.await();
              return call.run(index);
            }));
      }
      start.countDown();
      List<HttpResponse<String>> results = new ArrayList<>();
      for (Future<HttpResponse<String>> f : futures) {
        results.add(f.get());
      }
      return results;
    }
  }

  private int countJobs(String courseId) {
    return jdbc.sql("SELECT count(*) FROM jobs WHERE course_id = :id")
        .param("id", UUID.fromString(courseId))
        .query(Integer.class)
        .single();
  }

  private List<Boolean> enrollmentFlags(String courseId) {
    return jdbc.sql("SELECT deduplicated FROM enrollments WHERE course_id = :id")
        .param("id", UUID.fromString(courseId))
        .query(Boolean.class)
        .list();
  }
}
