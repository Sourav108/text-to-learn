package io.github.sourav108.texttolearn.course;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sourav108.texttolearn.job.JobProperties;
import io.github.sourav108.texttolearn.support.Api;
import io.github.sourav108.texttolearn.support.Await;
import io.github.sourav108.texttolearn.support.IntegrationTest;
import io.github.sourav108.texttolearn.support.TestJwts;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * One active generation per user. No worker answers these topics, so a job stays running (QUEUED or
 * OUTLINING) until the test moves it on.
 */
@IntegrationTest
class ActiveGenerationIT {

  @Value("${local.server.port}")
  private int port;

  @Autowired private JsonMapper json;
  @Autowired private JdbcClient jdbc;
  @Autowired private JobProperties jobProps;

  private Api api;
  private String alice;

  @BeforeEach
  void setUp() {
    api = new Api(port, json);
    alice = TestJwts.valid("auth0|active-" + UUID.randomUUID());
  }

  private static String key() {
    return UUID.randomUUID().toString();
  }

  private static String topic(String name) {
    return name + " " + UUID.randomUUID();
  }

  private JsonNode created(HttpResponse<String> r) {
    assertThat(r.statusCode()).as(r.body()).isEqualTo(202);
    return api.body(r);
  }

  private long courses(String topic) {
    return jdbc.sql("SELECT count(*) FROM courses WHERE topic_display = :t")
        .param("t", topic)
        .query(Long.class)
        .single();
  }

  private String jobStatus(String jobId) {
    return jdbc.sql("SELECT status FROM jobs WHERE id = :id")
        .param("id", UUID.fromString(jobId))
        .query(String.class)
        .single();
  }

  @Test
  void aSecondGenerationWhileTheFirstRunsIs409WithTheRunningJob() {
    JsonNode first = created(api.postCourse(alice, key(), topic("Active first")));
    String second = topic("Active second");

    HttpResponse<String> refused = api.postCourse(alice, key(), second);
    assertThat(refused.statusCode()).as(refused.body()).isEqualTo(409);
    JsonNode problem = api.body(refused);
    assertThat(problem.get("jobId").asString()).isEqualTo(first.get("jobId").asString());
    assertThat(problem.get("courseId").asString()).isEqualTo(first.get("courseId").asString());
    assertThat(problem.get("detail").asString()).contains("already have a course generating");
    // Nothing was queued for the refused request.
    assertThat(courses(second)).isZero();
    assertThat(
            jdbc.sql(
                    """
                    SELECT count(*) FROM course_requests r JOIN users u ON u.id = r.user_id
                    WHERE r.job_id <> :first AND u.auth0_sub LIKE 'auth0|active-%'
                      AND r.course_id IN (SELECT id FROM courses WHERE topic_display = :t)
                    """)
                .param("first", UUID.fromString(first.get("jobId").asString()))
                .param("t", second)
                .query(Long.class)
                .single())
        .isZero();
  }

  @Test
  void joiningAnExistingCourseIsUnaffected() {
    String mine = topic("Active mine");
    JsonNode own = created(api.postCourse(alice, key(), mine));
    String bob = TestJwts.valid("auth0|active-bob-" + UUID.randomUUID());
    String theirs = topic("Active theirs");
    JsonNode bobs = created(api.postCourse(bob, key(), theirs));

    // Alice joins Bob's running course, and asks for her own again: both are joins.
    JsonNode join = created(api.postCourse(alice, key(), theirs));
    assertThat(join.get("deduplicated").asBoolean()).isTrue();
    assertThat(join.get("jobId").asString()).isEqualTo(bobs.get("jobId").asString());
    JsonNode again = created(api.postCourse(alice, key(), mine));
    assertThat(again.get("deduplicated").asBoolean()).isTrue();
    assertThat(again.get("jobId").asString()).isEqualTo(own.get("jobId").asString());
    // Her own running job still blocks a new generation; the job she joined is Bob's.
    HttpResponse<String> refused = api.postCourse(alice, key(), topic("Active other"));
    assertThat(refused.statusCode()).isEqualTo(409);
    assertThat(api.body(refused).get("jobId").asString()).isEqualTo(own.get("jobId").asString());
  }

  @Test
  void aFinishedJobNoLongerBlocks() {
    JsonNode first = created(api.postCourse(alice, key(), topic("Active done")));
    jdbc.sql("UPDATE jobs SET status = 'COMPLETED', finished_at = now() WHERE id = :id")
        .param("id", UUID.fromString(first.get("jobId").asString()))
        .update();
    JsonNode next = created(api.postCourse(alice, key(), topic("Active next")));
    assertThat(next.get("deduplicated").asBoolean()).isFalse();
  }

  @Test
  void aStuckJobIsFailedAndDoesNotBlock() {
    JsonNode first = created(api.postCourse(alice, key(), topic("Active stuck")));
    String jobId = first.get("jobId").asString();
    // Age the job only once the relay has published it: publishing (QUEUED -> OUTLINING) sets
    // last_progress_at = now(), which would undo an ageing done before it. Nothing else touches an
    // OUTLINING job here (no worker answers), so the ageing then holds.
    Await.until("job OUTLINING", () -> "OUTLINING".equals(jobStatus(jobId)));
    jdbc.sql(
            """
            UPDATE jobs SET created_at = now() - make_interval(secs => :secs),
                            last_progress_at = now() - make_interval(secs => :secs)
            WHERE id = :id
            """)
        .param("secs", jobProps.maxAge().plusMinutes(1).toSeconds())
        .param("id", UUID.fromString(jobId))
        .update();
    assertThat(
            jdbc.sql(
                    "SELECT status = 'OUTLINING' AND last_progress_at < now() - make_interval(secs"
                        + " => :secs) FROM jobs WHERE id = :id")
                .param("secs", jobProps.maxAge().toSeconds())
                .param("id", UUID.fromString(jobId))
                .query(Boolean.class)
                .single())
        .as("the job is stuck before the second request")
        .isTrue();
    created(api.postCourse(alice, key(), topic("Active after stuck")));
    assertThat(jobStatus(jobId)).isEqualTo("FAILED");
  }

  @Test
  void concurrentRequestsStartOneGeneration() {
    List<CompletableFuture<HttpResponse<String>>> requests = new ArrayList<>();
    for (int i = 0; i < 4; i++) {
      String t = topic("Active race " + i);
      requests.add(CompletableFuture.supplyAsync(() -> api.postCourse(alice, key(), t)));
    }
    List<Integer> statuses = requests.stream().map(f -> f.join().statusCode()).sorted().toList();
    assertThat(statuses).containsExactly(202, 409, 409, 409);
  }
}
