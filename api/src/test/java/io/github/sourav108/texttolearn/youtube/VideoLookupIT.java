package io.github.sourav108.texttolearn.youtube;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sourav108.texttolearn.event.Topics;
import io.github.sourav108.texttolearn.support.Api;
import io.github.sourav108.texttolearn.support.Await;
import io.github.sourav108.texttolearn.support.FakeYouTube;
import io.github.sourav108.texttolearn.support.GeneratingCourse;
import io.github.sourav108.texttolearn.support.IntegrationTest;
import io.github.sourav108.texttolearn.support.KafkaTestClient;
import io.github.sourav108.texttolearn.support.TestJwts;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * Module videos: one YouTube search per distinct module query, cached in Postgres, looked up after
 * the outline is applied; quota exhaustion and errors never hold up lessons. The test plays the
 * worker (course.outlined with chosen videoQuery values); YouTube is {@link FakeYouTube}.
 */
@IntegrationTest
class VideoLookupIT {

  private static final Duration TIMEOUT = Duration.ofSeconds(20);

  @Value("${local.server.port}")
  private int port;

  @Autowired private JsonMapper json;
  @Autowired private KafkaTestClient kafka;
  @Autowired private JdbcClient jdbc;
  @Autowired private FakeYouTube youTube;
  @Autowired private VideoService videos;
  @Autowired private MeterRegistry meters;

  private Api api;
  private String tag;

  @BeforeEach
  void setUp() {
    api = new Api(port, json);
    tag = UUID.randomUUID().toString().substring(0, 8);
  }

  @AfterEach
  void clearQuota() {
    youTube.exhaustQuota();
    videos.clearQuotaBlock();
  }

  private record Started(String token, UUID jobId, UUID courseId, ObjectNode outlined) {}

  /** POST /courses, then course.outlined with these module queries (3 modules, 10 lessons). */
  private Started outline(String q1, String q2, String q3) {
    String token = TestJwts.valid("auth0|video-" + UUID.randomUUID());
    JsonNode body =
        api.body(
            api.postCourse(token, UUID.randomUUID().toString(), "Videos " + UUID.randomUUID()));
    UUID jobId = UUID.fromString(body.get("jobId").asString());
    UUID courseId = UUID.fromString(body.get("courseId").asString());
    kafka.await(
        Topics.COURSE_REQUESTED,
        rec -> courseId.toString().equals(rec.key()) && rec.value().contains(jobId.toString()),
        1,
        TIMEOUT);
    ObjectNode outlined = GeneratingCourse.fixture(json, "course.outlined", jobId, courseId);
    JsonNode modules = outlined.at("/payload/outline/modules");
    ((ObjectNode) modules.get(0)).put("videoQuery", q1);
    ((ObjectNode) modules.get(1)).put("videoQuery", q2);
    ((ObjectNode) modules.get(2)).put("videoQuery", q3);
    kafka.produce(Topics.COURSE_OUTLINED, courseId.toString(), json.writeValueAsString(outlined));
    return new Started(token, jobId, courseId, outlined);
  }

  private JsonNode course(Started s) {
    return api.body(api.get("/courses/" + s.courseId(), s.token()));
  }

  private void awaitFannedOut(Started s) {
    Await.until(
        "10 lessons queued",
        () ->
            jdbc.sql("SELECT count(*) FROM lessons WHERE course_id = :c AND status = 'QUEUED'")
                    .param("c", s.courseId())
                    .query(Long.class)
                    .single()
                == GeneratingCourse.LESSONS);
  }

  private double lookups(String outcome) {
    var counter = meters.find("ttl.youtube.lookups").tag("outcome", outcome).counter();
    return counter == null ? 0 : counter.count();
  }

  private long cacheRows(List<String> queries) {
    return jdbc.sql("SELECT count(*) FROM video_cache WHERE query_norm IN (:q)")
        .param("q", queries.stream().map(VideoQueries::normalize).toList())
        .query(Long.class)
        .single();
  }

  @Test
  void searchesOncePerDistinctModuleQueryAndServesTheCachedVideos() {
    String a = "closures " + tag;
    String b = "event loop " + tag;
    // Module 3 repeats module 1's query with different case and spacing: same cache row.
    Started s = outline(a, b, "  CLOSURES   " + tag.toUpperCase() + " ");

    Await.until(
        "videos for every module",
        () -> {
          JsonNode modules = course(s).get("modules");
          if (modules.size() != 3) {
            return false; // the outline is not applied yet
          }
          for (JsonNode m : modules) {
            if (m.get("videos").isEmpty()) {
              return false;
            }
          }
          return true;
        });
    assertThat(youTube.queries())
        .as(
            "raw: %s parsed: %s course: %s",
            youTube.rawQueryStrings(), youTube.queries(), course(s))
        .filteredOn(q -> q.toLowerCase().contains(tag))
        .containsExactlyInAnyOrder(a, b);

    JsonNode module = course(s).get("modules").get(0);
    assertThat(module.get("videoQuery").asString()).isEqualTo(a);
    assertThat(module.get("videoSearchUrl").asString())
        .isEqualTo("https://www.youtube.com/results?search_query=closures+" + tag);
    JsonNode first = module.get("videos").get(0);
    assertThat(first.get("videoId").asString()).isEqualTo("vid1");
    // HTML entities in search.list titles are decoded.
    assertThat(first.get("title").asString()).isEqualTo(a + ": Tom & Jerry's guide");
    assertThat(first.get("channelTitle").asString()).isEqualTo("Chan \"One\"");
    assertThat(first.get("thumbnailUrl").asString()).startsWith("https://i.ytimg.com/");
    assertThat(module.get("videos").get(1).get("thumbnailUrl").isNull()).isTrue();

    // The key never reaches a client, and never goes in a URL.
    assertThat(api.get("/courses/" + s.courseId(), s.token()).body())
        .doesNotContain(FakeYouTube.KEY);
    assertThat(youTube.rawQueryStrings()).noneMatch(q -> q.contains(FakeYouTube.KEY));
  }

  @Test
  void aRedeliveredOutlineOrAnotherCourseWithTheSameQueriesCostsNoSearch() {
    String a = "recursion " + tag;
    String b = "memoization " + tag;
    String c = "dynamic programming " + tag;
    Started s = outline(a, b, c);
    Await.until(
        "three searches", () -> youTube.count(a) + youTube.count(b) + youTube.count(c) == 3);
    Await.until("cached", () -> !course(s).at("/modules/2/videos").isEmpty());

    // The same course.outlined again (a redelivery): ignored, and the lookup finds the cache.
    kafka.produce(
        Topics.COURSE_OUTLINED, s.courseId().toString(), json.writeValueAsString(s.outlined()));
    // Another course whose modules ask for the same videos.
    Started other = outline(c, b, a);
    awaitFannedOut(other);
    assertThat(course(other).at("/modules/0/videos").size()).isEqualTo(2);
    // Run both lookups here too, so the counts below follow them whatever the async ones did.
    videos.resolve(s.courseId());
    videos.resolve(other.courseId());

    assertThat(youTube.count(a)).isEqualTo(1);
    assertThat(youTube.count(b)).isEqualTo(1);
    assertThat(youTube.count(c)).isEqualTo(1);
  }

  @Test
  void quotaExhaustionLeavesSearchLinksAndStopsSearchingButNeverHoldsUpLessons() {
    String exhausted = "quota-exhausted " + tag;
    String later1 = "after quota one " + tag;
    String later2 = "after quota two " + tag;
    double skippedBefore = lookups("skipped_quota");
    Started s = outline(exhausted, later1, later2);

    // Lessons fan out regardless of YouTube.
    awaitFannedOut(s);
    assertThat(
            jdbc.sql("SELECT status FROM jobs WHERE id = :j")
                .param("j", s.jobId())
                .query(String.class)
                .single())
        .isEqualTo("GENERATING");

    // The first module hits the quota; the lookup skips the other two without calling YouTube.
    Await.until("quota hit, rest skipped", () -> lookups("skipped_quota") >= skippedBefore + 2);
    assertThat(youTube.count(exhausted)).isEqualTo(1);
    assertThat(youTube.count(later1) + youTube.count(later2)).isZero();
    assertThat(cacheRows(List.of(exhausted, later1, later2))).isZero();

    // Later lookups skip YouTube too, until the quota resets.
    videos.resolve(s.courseId());
    assertThat(youTube.count(exhausted)).isEqualTo(1);

    for (JsonNode m : course(s).get("modules")) {
      assertThat(m.get("videos").isEmpty()).isTrue();
      assertThat(m.get("videoSearchUrl").asString())
          .startsWith("https://www.youtube.com/results?search_query=");
    }

    // Once the quota resets, reading the course catches up on the modules it missed.
    youTube.resetQuota();
    videos.clearQuotaBlock();
    Await.until("videos after the reset", () -> !course(s).at("/modules/2/videos").isEmpty());
    assertThat(youTube.count(later1)).isEqualTo(1);
    assertThat(youTube.count(later2)).isEqualTo(1);
    assertThat(youTube.count(exhausted)).isEqualTo(2);
  }

  @Test
  void aFailedSearchCachesNothingAndIsTriedAgainLater() {
    String broken = "server-error " + tag;
    Started s = outline(broken, "fine one " + tag, "fine two " + tag);
    awaitFannedOut(s);
    Await.until("both good modules cached", () -> !course(s).at("/modules/2/videos").isEmpty());
    assertThat(youTube.count(broken)).isEqualTo(1);
    assertThat(cacheRows(List.of(broken))).isZero();
    assertThat(course(s).at("/modules/0/videos").isEmpty()).isTrue();

    // Reads do not hammer a failing query: it waits out the error backoff.
    course(s);
    videos.resolve(s.courseId());
    assertThat(youTube.count(broken)).isEqualTo(1);

    videos.clearQuotaBlock(); // also clears error backoffs
    videos.resolve(s.courseId());
    assertThat(youTube.count(broken)).isEqualTo(2);
  }
}
