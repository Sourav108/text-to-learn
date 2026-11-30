package io.github.sourav108.texttolearn.cost;

import io.github.sourav108.texttolearn.common.ApiException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * {@code GET /admin/cost-report}: calls, tokens, ESTIMATED cost and dedupe savings in {@code [from,
 * to)}. Needs the {@code admin:reports} permission (see SecurityConfig).
 *
 * <ul>
 *   <li>{@code from}, {@code to}: ISO-8601 instants; default the last 7 days. At most 366 days.
 *   <li>{@code top}: how many courses and users to list (default 10, at most 100).
 * </ul>
 */
@RestController
public class CostReportController {

  static final Duration DEFAULT_RANGE = Duration.ofDays(7);
  static final Duration MAX_RANGE = Duration.ofDays(366);

  private final CostReportService reports;
  private final Clock clock;

  public CostReportController(CostReportService reports, Clock clock) {
    this.reports = reports;
    this.clock = clock;
  }

  @GetMapping("/admin/cost-report")
  CostReportService.Report report(
      @RequestParam(required = false) String from,
      @RequestParam(required = false) String to,
      @RequestParam(defaultValue = "10") int top) {
    Instant end = to == null ? clock.instant() : instant("to", to);
    Instant start = from == null ? end.minus(DEFAULT_RANGE) : instant("from", from);
    if (!start.isBefore(end)) {
      throw ApiException.badRequest("from must be before to");
    }
    if (Duration.between(start, end).compareTo(MAX_RANGE) > 0) {
      throw ApiException.badRequest("the range is at most 366 days");
    }
    if (top < 1 || top > 100) {
      throw ApiException.badRequest("top must be between 1 and 100");
    }
    return reports.report(start, end, top);
  }

  private static Instant instant(String name, String value) {
    try {
      return Instant.parse(value);
    } catch (DateTimeParseException e) {
      throw ApiException.badRequest(
          name + " must be an ISO-8601 instant, e.g. 2026-11-30T00:00:00Z");
    }
  }
}
