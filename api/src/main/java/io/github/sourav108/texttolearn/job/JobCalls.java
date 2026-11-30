package io.github.sourav108.texttolearn.job;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

/**
 * {@code GET /jobs/{id}/calls}: every LLM call the workers reported for the job, in the order they
 * were recorded, and which provider and model served each finished lesson. This is what the UI's
 * engineering panel shows: retries (a call that was not {@code OK} followed by another for the same
 * lesson), failover (a change of provider within one delivery) and redeliveries (several {@code
 * eventId}s for one lesson).
 *
 * <p>Calls arrive with a task's <em>result</em>, so they are known only once a lesson (or the
 * outline) has finished: a retry in progress is not visible until then. Estimated cost is not
 * included; it is in the admin cost report.
 */
public record JobCalls(UUID jobId, List<Call> calls, List<Served> servedBy) {

  public JobCalls {
    calls = List.copyOf(calls);
    servedBy = List.copyOf(servedBy);
  }

  /**
   * One reported call. {@code eventId} identifies the result event (one delivery of a task) it came
   * with, and {@code seq} its position there; {@code lessonId} is null for the outline.
   */
  public record Call(
      UUID eventId,
      int seq,
      UUID lessonId,
      String purpose,
      String provider,
      String model,
      String outcome,
      int latencyMs,
      int promptTokens,
      int completionTokens,
      OffsetDateTime createdAt) {}

  /** The provider and model whose output was accepted for a SUCCEEDED lesson. */
  public record Served(UUID lessonId, String provider, String model) {}
}
