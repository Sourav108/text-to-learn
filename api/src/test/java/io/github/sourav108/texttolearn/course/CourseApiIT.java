package io.github.sourav108.texttolearn.course;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sourav108.texttolearn.support.Api;
import io.github.sourav108.texttolearn.support.ControllableGenerator;
import io.github.sourav108.texttolearn.support.IntegrationTest;
import io.github.sourav108.texttolearn.support.TestJwts;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@IntegrationTest
class CourseApiIT {

  @Value("${local.server.port}")
  private int port;

  @Autowired private JsonMapper json;
  @Autowired private JdbcClient jdbc;
  @Autowired private ControllableGenerator generator;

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
  }

  @AfterEach
  void resetGenerator() {
    generator.setDelay(Duration.ZERO);
  }

  private static String key() {
    return UUID.randomUUID().toString();
  }

  private String norm(String t) {
    return TopicNormalizer.normalize(t).norm();
  }

  @Test
  void createsACourseSynchronouslyAndServesIt() {
    HttpResponse<String> response = api.postCourse(alice, key(), topic);

    assertThat(response.statusCode()).isEqualTo(202);
    JsonNode body = api.body(response);
    String jobId = body.get("jobId").asString();
    String courseId = body.get("courseId").asString();
    assertThat(body.get("deduplicated").asBoolean()).isFalse();
    assertThat(response.headers().firstValue("Location")).hasValue("/jobs/" + jobId);
    assertThat(api.body(api.get("/courses/" + courseId, alice)).get("currentJobId").asString())
        .isEqualTo(jobId);

    JsonNode job = api.body(api.get("/jobs/" + jobId, alice));
    assertThat(job.get("status").asString()).isEqualTo("COMPLETED");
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
    assertThat(generator.callsFor(norm(topic))).isEqualTo(1);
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
    assertThat(generator.callsFor(norm(topic))).isEqualTo(1);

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
    generator.failNextFor(norm(topic));

    JsonNode failed = api.body(api.postCourse(alice, key(), topic));
    String courseId = failed.get("courseId").asString();
    JsonNode failedJob = api.body(api.get("/jobs/" + failed.get("jobId").asString(), alice));
    assertThat(failedJob.get("status").asString()).isEqualTo("FAILED");
    assertThat(failedJob.get("error").asString()).isEqualTo("injected failure");
    JsonNode failedCourse = api.body(api.get("/courses/" + courseId, alice));
    assertThat(failedCourse.get("status").asString()).isEqualTo("FAILED");
    assertThat(failedCourse.get("modules")).isEmpty();

    JsonNode retry = api.body(api.postCourse(bob, key(), topic));

    assertThat(retry.get("deduplicated").asBoolean()).isFalse();
    assertThat(retry.get("courseId").asString()).isEqualTo(courseId);
    assertThat(retry.get("jobId")).isNotEqualTo(failed.get("jobId"));
    assertThat(
            api.body(api.get("/jobs/" + retry.get("jobId").asString(), bob))
                .get("status")
                .asString())
        .isEqualTo("COMPLETED");
    assertThat(api.body(api.get("/courses/" + courseId, alice)).get("status").asString())
        .isEqualTo("READY");
    assertThat(generator.callsFor(norm(topic))).isEqualTo(2);
  }

  @Test
  void retryingAFailedCourseRepointsEveryEnrolleeAtTheNewJob() throws Exception {
    // Alice's generation will fail after 800 ms; Carol joins while it is still running.
    generator.failNextFor(norm(topic));
    generator.setDelay(Duration.ofMillis(800));
    JsonNode aliceResult;
    JsonNode carolResult;
    UUID courseId;
    try (ExecutorService pool = Executors.newSingleThreadExecutor()) {
      Future<HttpResponse<String>> aliceCall =
          pool.submit(() -> api.postCourse(alice, key(), topic));
      courseId = awaitCourseFor(norm(topic));
      carolResult = api.body(api.postCourse(carol, key(), topic));
      aliceResult = api.body(aliceCall.get());
    }
    generator.setDelay(Duration.ZERO);
    String failedJob = aliceResult.get("jobId").asString();
    assertThat(carolResult.get("deduplicated").asBoolean()).isTrue();
    assertThat(carolResult.get("jobId").asString()).isEqualTo(failedJob);
    assertThat(api.body(api.get("/jobs/" + failedJob, carol)).get("status").asString())
        .isEqualTo("FAILED");

    // Bob's request retries the FAILED course with a new job.
    JsonNode retry = api.body(api.postCourse(bob, key(), topic));
    String newJob = retry.get("jobId").asString();
    assertThat(newJob).isNotEqualTo(failedJob);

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

  private UUID awaitCourseFor(String topicNorm) throws InterruptedException {
    for (int i = 0; i < 250; i++) {
      List<UUID> ids =
          jdbc.sql("SELECT id FROM courses WHERE topic_norm = :norm")
              .param("norm", topicNorm)
              .query(UUID.class)
              .list();
      if (!ids.isEmpty()) {
        return ids.getFirst();
      }
      Thread.sleep(20);
    }
    throw new AssertionError("course for " + topicNorm + " was never created");
  }

  @Test
  void concurrentRequestsForOneTopicGenerateExactlyOnce() throws Exception {
    generator.setDelay(Duration.ofMillis(300));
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
    assertThat(generator.callsFor(norm(topic))).isEqualTo(1);
    String courseId = courseIds.iterator().next();
    assertThat(countJobs(courseId)).isEqualTo(1);
    assertThat(enrollmentFlags(courseId)).hasSize(users);
  }

  @Test
  void concurrentReplaysOfOneKeyCreateOneJob() throws Exception {
    generator.setDelay(Duration.ofMillis(200));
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
