package io.github.sourav108.texttolearn.cost;

import java.math.BigDecimal;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.JsonNode;

/**
 * Writes the LLM calls in a result event's {@code payload.usage.calls} to {@code llm_calls}, with
 * an estimated cost from the {@link PriceTable}.
 *
 * <p>Calls are recorded whether or not the result itself is applied: a stale or duplicate
 * <i>result</i> for a redelivered <i>task</i> still made real calls. A redelivered <i>event</i> is
 * recorded once ({@code (event_id, seq)} is unique). Calls for a job that does not exist (or is not
 * the event's course's) are skipped, so a stray event never fails on a foreign key; a lesson that
 * no longer exists is recorded without its id.
 */
@Component
public class LlmCallRecorder {

  private final JdbcClient jdbc;
  private final PriceTable prices;

  public LlmCallRecorder(JdbcClient jdbc, PriceTable prices) {
    this.jdbc = jdbc;
    this.prices = prices;
  }

  /** Records the event's calls; returns how many rows were new. */
  @Transactional(propagation = Propagation.MANDATORY)
  public int record(JsonNode event) {
    UUID eventId = UUID.fromString(event.path("eventId").asString());
    UUID jobId = UUID.fromString(event.path("jobId").asString());
    UUID courseId = UUID.fromString(event.path("courseId").asString());
    String lesson = event.path("payload").path("lessonId").asString("");
    UUID lessonId = lesson.isEmpty() ? null : UUID.fromString(lesson);

    int inserted = 0;
    int seq = 0;
    for (JsonNode call : event.path("payload").path("usage").path("calls")) {
      String provider = call.path("provider").asString();
      String model = call.path("model").asString();
      long in = call.path("promptTokens").asLong(0);
      long out = call.path("completionTokens").asLong(0);
      BigDecimal cost = prices.estimate(provider, model, in, out).orElse(null);
      inserted +=
          jdbc.sql(
                  """
                  INSERT INTO llm_calls (event_id, seq, job_id, course_id, lesson_id, purpose,
                                         provider, model, prompt_tokens, completion_tokens,
                                         latency_ms, outcome, est_cost_usd)
                  SELECT :event, :seq, :job, :course,
                         (SELECT id FROM lessons WHERE id = :lesson), :purpose, :provider, :model,
                         :in, :out, :latency, :outcome, :cost
                  WHERE EXISTS (SELECT 1 FROM jobs WHERE id = :job AND course_id = :course)
                  ON CONFLICT (event_id, seq) DO NOTHING
                  """)
              .param("event", eventId)
              .param("seq", seq++)
              .param("job", jobId)
              .param("course", courseId)
              .param("lesson", lessonId)
              .param("purpose", call.path("purpose").asString())
              .param("provider", provider)
              .param("model", model)
              .param("in", (int) Math.min(in, Integer.MAX_VALUE))
              .param("out", (int) Math.min(out, Integer.MAX_VALUE))
              .param("latency", (int) Math.min(call.path("latencyMs").asLong(0), Integer.MAX_VALUE))
              .param("outcome", call.path("outcome").asString())
              .param("cost", cost)
              .update();
    }
    return inserted;
  }
}
