package io.github.sourav108.texttolearn.event;

import io.github.sourav108.texttolearn.common.UuidV7;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/** Builds event envelopes (contracts/events/envelope.schema.json), version 1. */
@Component
public class EventFactory {

  public static final int SCHEMA_VERSION = 1;

  private final JsonMapper json;

  public EventFactory(JsonMapper json) {
    this.json = json;
  }

  /** A new envelope; fill in the returned payload object. */
  public Envelope envelope(String type, UUID jobId, UUID courseId, int attempt) {
    ObjectNode event = json.createObjectNode();
    event.put("eventId", UuidV7.next().toString());
    event.put("type", type);
    event.put("schemaVersion", SCHEMA_VERSION);
    event.put("occurredAt", Instant.now().truncatedTo(ChronoUnit.MILLIS).toString());
    event.put("jobId", jobId.toString());
    event.put("courseId", courseId.toString());
    event.put("attempt", attempt);
    return new Envelope(event, event.putObject("payload"));
  }

  /** An envelope and its payload node (part of the envelope). */
  public record Envelope(ObjectNode event, ObjectNode payload) {}
}
