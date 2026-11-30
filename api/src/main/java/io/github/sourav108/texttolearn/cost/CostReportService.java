package io.github.sourav108.texttolearn.cost;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

/**
 * The admin cost report ({@code GET /admin/cost-report}): LLM calls, tokens and ESTIMATED cost over
 * a time range, per model, per course and per user, and what dedupe saved.
 *
 * <ul>
 *   <li>Calls count by {@code llm_calls.created_at} in {@code [from, to)}; cost is the stored
 *       estimate (NULL estimates are reported as unpriced calls, not as zero).
 *   <li>A user's cost is that of the jobs they requested: users who joined a course via dedupe cost
 *       nothing, which is the point of dedupe.
 *   <li>Dedupe: {@code POST /courses} decisions in {@code [from, to)}. A hit saved one generation:
 *       the tokens and estimated cost of the job it joined (all its calls, whenever made; a job
 *       still in flight counts what it has spent so far).
 * </ul>
 */
@Service
public class CostReportService {

  /** Says what the money figures are, in every report. */
  public static final String COST_BASIS =
      "ESTIMATE: tokens priced at the configured paid-tier list prices (ttl.cost.prices), not"
          + " billing data. Free-tier calls are not billed; calls with no matching price are"
          + " counted in unpricedCalls and excluded from the estimate.";

  public record Totals(
      long calls,
      Map<String, Long> byOutcome,
      long promptTokens,
      long completionTokens,
      BigDecimal estimatedCostUsd,
      long unpricedCalls) {}

  public record ModelRow(
      String provider,
      String model,
      long calls,
      long promptTokens,
      long completionTokens,
      BigDecimal estimatedCostUsd,
      long unpricedCalls) {}

  public record CourseRow(
      UUID courseId, String topic, long calls, long tokens, BigDecimal estimatedCostUsd) {}

  public record UserRow(UUID userId, long calls, long tokens, BigDecimal estimatedCostUsd) {}

  public record Dedupe(
      long requests,
      long generated,
      long retried,
      long deduplicated,
      Double hitRate,
      long tokensSaved,
      BigDecimal estimatedCostSavedUsd,
      Double tokensSavedPer100Requests,
      BigDecimal estimatedCostSavedPer100RequestsUsd) {}

  public record Report(
      Instant from,
      Instant to,
      String costBasis,
      Totals calls,
      List<ModelRow> byModel,
      List<CourseRow> topCourses,
      List<UserRow> topUsers,
      Dedupe dedupe) {}

  private final JdbcClient jdbc;

  public CostReportService(JdbcClient jdbc) {
    this.jdbc = jdbc;
  }

  public Report report(Instant from, Instant to, int top) {
    OffsetDateTime f = OffsetDateTime.ofInstant(from, ZoneOffset.UTC);
    OffsetDateTime t = OffsetDateTime.ofInstant(to, ZoneOffset.UTC);
    return new Report(
        from,
        to,
        COST_BASIS,
        totals(f, t),
        byModel(f, t),
        topCourses(f, t, top),
        topUsers(f, t, top),
        dedupe(f, t));
  }

  private Totals totals(OffsetDateTime f, OffsetDateTime t) {
    Map<String, Long> byOutcome = new LinkedHashMap<>();
    jdbc.sql(
            """
            SELECT outcome, count(*) AS n FROM llm_calls
            WHERE created_at >= :f AND created_at < :t GROUP BY outcome ORDER BY outcome
            """)
        .param("f", f)
        .param("t", t)
        .query((rs, i) -> byOutcome.put(rs.getString("outcome"), rs.getLong("n")))
        .list();
    return jdbc.sql(
            """
            SELECT count(*) AS calls, coalesce(sum(prompt_tokens), 0) AS p,
                   coalesce(sum(completion_tokens), 0) AS c,
                   coalesce(sum(est_cost_usd), 0) AS cost,
                   count(*) FILTER (WHERE est_cost_usd IS NULL) AS unpriced
            FROM llm_calls WHERE created_at >= :f AND created_at < :t
            """)
        .param("f", f)
        .param("t", t)
        .query((rs, i) ->
            new Totals(
                rs.getLong("calls"),
                byOutcome,
                rs.getLong("p"),
                rs.getLong("c"),
                money(rs.getBigDecimal("cost")),
                rs.getLong("unpriced")))
        .single();
  }

  private List<ModelRow> byModel(OffsetDateTime f, OffsetDateTime t) {
    return jdbc.sql(
            """
            SELECT provider, model, count(*) AS calls, sum(prompt_tokens) AS p,
                   sum(completion_tokens) AS c, coalesce(sum(est_cost_usd), 0) AS cost,
                   count(*) FILTER (WHERE est_cost_usd IS NULL) AS unpriced
            FROM llm_calls WHERE created_at >= :f AND created_at < :t
            GROUP BY provider, model ORDER BY cost DESC, calls DESC, provider, model
            """)
        .param("f", f)
        .param("t", t)
        .query((rs, i) ->
            new ModelRow(
                rs.getString("provider"),
                rs.getString("model"),
                rs.getLong("calls"),
                rs.getLong("p"),
                rs.getLong("c"),
                money(rs.getBigDecimal("cost")),
                rs.getLong("unpriced")))
        .list();
  }

  private List<CourseRow> topCourses(OffsetDateTime f, OffsetDateTime t, int top) {
    return jdbc.sql(
            """
            SELECT l.course_id, c.topic_display, count(*) AS calls,
                   sum(l.prompt_tokens + l.completion_tokens) AS tokens,
                   coalesce(sum(l.est_cost_usd), 0) AS cost
            FROM llm_calls l JOIN courses c ON c.id = l.course_id
            WHERE l.created_at >= :f AND l.created_at < :t
            GROUP BY l.course_id, c.topic_display ORDER BY cost DESC, tokens DESC LIMIT :top
            """)
        .param("f", f)
        .param("t", t)
        .param("top", top)
        .query((rs, i) ->
            new CourseRow(
                rs.getObject("course_id", UUID.class),
                rs.getString("topic_display"),
                rs.getLong("calls"),
                rs.getLong("tokens"),
                money(rs.getBigDecimal("cost"))))
        .list();
  }

  private List<UserRow> topUsers(OffsetDateTime f, OffsetDateTime t, int top) {
    return jdbc.sql(
            """
            SELECT j.requested_by, count(*) AS calls,
                   sum(l.prompt_tokens + l.completion_tokens) AS tokens,
                   coalesce(sum(l.est_cost_usd), 0) AS cost
            FROM llm_calls l JOIN jobs j ON j.id = l.job_id
            WHERE l.created_at >= :f AND l.created_at < :t
            GROUP BY j.requested_by ORDER BY cost DESC, tokens DESC LIMIT :top
            """)
        .param("f", f)
        .param("t", t)
        .param("top", top)
        .query((rs, i) ->
            new UserRow(
                rs.getObject("requested_by", UUID.class),
                rs.getLong("calls"),
                rs.getLong("tokens"),
                money(rs.getBigDecimal("cost"))))
        .list();
  }

  private Dedupe dedupe(OffsetDateTime f, OffsetDateTime t) {
    return jdbc.sql(
            """
            WITH r AS (
              SELECT outcome, job_id FROM course_requests WHERE created_at >= :f AND created_at < :t
            ), job_cost AS (
              SELECT job_id, sum(prompt_tokens + completion_tokens) AS tokens,
                     coalesce(sum(est_cost_usd), 0) AS cost
              FROM llm_calls WHERE job_id IN (SELECT job_id FROM r WHERE outcome = 'DEDUPLICATED')
              GROUP BY job_id
            )
            SELECT count(*) AS requests,
                   count(*) FILTER (WHERE outcome = 'GENERATED') AS generated,
                   count(*) FILTER (WHERE outcome = 'RETRIED') AS retried,
                   count(*) FILTER (WHERE outcome = 'DEDUPLICATED') AS deduplicated,
                   coalesce(sum(jc.tokens) FILTER (WHERE outcome = 'DEDUPLICATED'), 0) AS tokens_saved,
                   coalesce(sum(jc.cost) FILTER (WHERE outcome = 'DEDUPLICATED'), 0) AS cost_saved
            FROM r LEFT JOIN job_cost jc ON jc.job_id = r.job_id
            """)
        .param("f", f)
        .param("t", t)
        .query((rs, i) -> {
          long requests = rs.getLong("requests");
          long tokensSaved = rs.getLong("tokens_saved");
          BigDecimal costSaved = money(rs.getBigDecimal("cost_saved"));
          return new Dedupe(
              requests,
              rs.getLong("generated"),
              rs.getLong("retried"),
              rs.getLong("deduplicated"),
              requests == 0 ? null : rs.getLong("deduplicated") / (double) requests,
              tokensSaved,
              costSaved,
              requests == 0 ? null : tokensSaved * 100.0 / requests,
              requests == 0
                  ? null
                  : costSaved
                      .multiply(BigDecimal.valueOf(100))
                      .divide(BigDecimal.valueOf(requests), 8, RoundingMode.HALF_UP));
        })
        .single();
  }

  private static BigDecimal money(BigDecimal v) {
    return v == null ? BigDecimal.ZERO : v.setScale(8, RoundingMode.HALF_UP).stripTrailingZeros();
  }
}
