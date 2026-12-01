package io.github.sourav108.texttolearn.youtube;

import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicReference;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.json.JsonMapper;

/**
 * Videos for modules: one YouTube search per distinct module {@code videoQuery}, cached in {@code
 * video_cache} (PLAN.md, Kafka Topics, course.outlined).
 *
 * <p>Lookups run after the outline transaction committed, on their own virtual thread, so neither a
 * slow YouTube nor a failure can hold up the consumer or lesson fan-out. Nothing here can fail a
 * lesson or a course: a module without a cached result shows a YouTube search link instead.
 *
 * <ul>
 *   <li><b>Quota exhausted</b> ({@code quotaExceeded}): no row is written and every search is
 *       skipped until the next midnight Pacific, when YouTube's daily quota resets, so one
 *       exhausted day costs one failed call, not one per module.
 *   <li><b>Any other failure:</b> logged and counted; no row. The query is not tried again for 10
 *       minutes on this replica, then the next lookup that needs it searches again.
 *   <li><b>Catching up:</b> the lookup is fire-and-forget (the Kafka offset is committed before it
 *       finishes), so a restart can lose it. Reading a course whose modules have nothing cached
 *       starts a lookup again ({@link #resolveLater}), bounded by the cache, the quota block, the
 *       error backoff and the in-flight set; so does a later course with the same queries.
 *   <li><b>Duplicates:</b> the cache is read first, and a query already being searched on this
 *       replica is not searched twice at once, so a redelivered outline costs no quota.
 * </ul>
 */
@Service
public class VideoService {

  private static final Logger log = LoggerFactory.getLogger(VideoService.class);

  /** After a failed search (not quota), the query is not tried again for this long. */
  private static final java.time.Duration ERROR_BACKOFF = java.time.Duration.ofMinutes(10);

  private static final ZoneId QUOTA_ZONE = ZoneId.of("America/Los_Angeles");
  private static final TypeReference<List<Video>> VIDEO_LIST = new TypeReference<>() {};

  private final JdbcClient jdbc;
  private final JsonMapper json;
  private final YouTubeClient client;
  private final YouTubeProperties props;
  private final Clock clock;
  private final MeterRegistry meters;
  private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
  private final Set<String> inFlight = ConcurrentHashMap.newKeySet();
  private final Map<String, Instant> failedAt = new ConcurrentHashMap<>();
  private final AtomicReference<Instant> quotaBlockedUntil = new AtomicReference<>(Instant.MIN);

  public VideoService(
      JdbcClient jdbc,
      JsonMapper json,
      YouTubeClient client,
      YouTubeProperties props,
      Clock clock,
      MeterRegistry meters) {
    this.jdbc = jdbc;
    this.json = json;
    this.client = client;
    this.props = props;
    this.clock = clock;
    this.meters = meters;
    log.info("YouTube lookups {}", props.enabled() ? "enabled" : "disabled (no YOUTUBE_API_KEY)");
  }

  /** Looks up videos for every module of the course in the background. Never throws. */
  public void resolveLater(UUID courseId) {
    if (!props.enabled()) {
      return;
    }
    try {
      executor.execute(() -> resolve(courseId));
    } catch (RejectedExecutionException e) {
      log.debug("video lookup skipped for course {}: shutting down", courseId);
    }
  }

  /** Searches each of the course's module queries that has no fresh cached result. Never throws. */
  public void resolve(UUID courseId) {
    try {
      List<String> queries =
          jdbc.sql(
                  "SELECT video_query FROM modules WHERE course_id = :c AND video_query IS NOT NULL"
                      + " ORDER BY position")
              .param("c", courseId)
              .query(String.class)
              .list();
      Map<String, String> byNorm = new LinkedHashMap<>(); // module order
      for (String q : queries) {
        byNorm.putIfAbsent(VideoQueries.normalize(q), q);
      }
      for (Map.Entry<String, String> e : byNorm.entrySet()) {
        resolveQuery(e.getKey(), e.getValue());
      }
    } catch (RuntimeException e) {
      log.warn("video lookup for course {} failed: {}", courseId, e.toString());
      count("error");
    }
  }

  private void resolveQuery(String norm, String query) {
    if (norm.isEmpty() || isFresh(norm)) {
      count("cached");
      return;
    }
    if (clock.instant().isBefore(quotaBlockedUntil.get())) {
      count("skipped_quota");
      return;
    }
    if (clock.instant().isBefore(failedAt.getOrDefault(norm, Instant.MIN).plus(ERROR_BACKOFF))) {
      count("skipped_error");
      return;
    }
    if (!inFlight.add(norm)) {
      count("in_flight");
      return;
    }
    try {
      // Another lookup may have cached it between the check above and taking the in-flight slot.
      if (isFresh(norm)) {
        count("cached");
        return;
      }
      List<Video> videos = client.search(query);
      jdbc.sql(
              """
              INSERT INTO video_cache (query_norm, results, fetched_at)
              VALUES (:q, CAST(:r AS jsonb), now())
              ON CONFLICT (query_norm) DO UPDATE
                SET results = EXCLUDED.results, fetched_at = EXCLUDED.fetched_at
              """)
          .param("q", norm)
          .param("r", json.writeValueAsString(videos))
          .update();
      failedAt.remove(norm);
      count("searched");
    } catch (YouTubeClient.QuotaExceededException e) {
      Instant until = nextQuotaReset();
      quotaBlockedUntil.set(until);
      log.warn(
          "{}; skipping YouTube searches until {} (modules show a search link)",
          e.getMessage(),
          until);
      count("quota_exceeded");
    } catch (RuntimeException e) {
      failedAt.put(norm, clock.instant());
      log.warn("YouTube search for module query failed: {}", e.getMessage());
      count("error");
    } finally {
      inFlight.remove(norm);
    }
  }

  private boolean isFresh(String norm) {
    return jdbc.sql(
                "SELECT count(*) FROM video_cache WHERE query_norm = :q AND fetched_at > :since")
            .param("q", norm)
            .param("since", java.sql.Timestamp.from(clock.instant().minus(props.cacheTtl())))
            .query(Long.class)
            .single()
        > 0;
  }

  /** Cached videos by normalised query, for the given raw module queries. Missing = not cached. */
  public Map<String, List<Video>> cached(Collection<String> rawQueries) {
    Set<String> norms = new LinkedHashSet<>();
    for (String q : rawQueries) {
      if (q != null) {
        norms.add(VideoQueries.normalize(q));
      }
    }
    Map<String, List<Video>> found = new HashMap<>();
    if (norms.isEmpty()) {
      return found;
    }
    jdbc.sql(
            "SELECT query_norm, results::text AS results FROM video_cache WHERE query_norm IN (:q)")
        .param("q", norms)
        .query(rs -> {
          found.put(
              rs.getString("query_norm"), json.readValue(rs.getString("results"), VIDEO_LIST));
        });
    return found;
  }

  /** Videos for one module query (empty if none cached). */
  public List<Video> cachedFor(String rawQuery) {
    if (rawQuery == null) {
      return List.of();
    }
    return cached(List.of(rawQuery)).getOrDefault(VideoQueries.normalize(rawQuery), List.of());
  }

  /** Forgets the quota block and error backoffs (YouTube's reset, or tests). */
  public void clearQuotaBlock() {
    quotaBlockedUntil.set(Instant.MIN);
    failedAt.clear();
  }

  Instant nextQuotaReset() {
    LocalDate today = clock.instant().atZone(QUOTA_ZONE).toLocalDate();
    return today.plusDays(1).atStartOfDay(QUOTA_ZONE).toInstant();
  }

  private void count(String outcome) {
    meters.counter("ttl.youtube.lookups", "outcome", outcome).increment();
  }

  @PreDestroy
  void shutdown() {
    executor.shutdownNow();
  }
}
