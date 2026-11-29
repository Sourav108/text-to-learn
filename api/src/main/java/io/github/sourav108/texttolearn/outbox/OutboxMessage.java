package io.github.sourav108.texttolearn.outbox;

import java.util.Map;
import java.util.UUID;

/**
 * One unpublished outbox row. {@code payload} is the event envelope as JSON; {@code jobId} is the
 * envelope's {@code jobId}.
 */
public record OutboxMessage(
    long id, String topic, String key, String payload, Map<String, String> headers, UUID jobId) {

  public OutboxMessage {
    headers = Map.copyOf(headers);
  }
}
