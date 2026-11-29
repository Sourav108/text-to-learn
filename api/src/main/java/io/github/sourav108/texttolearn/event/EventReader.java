package io.github.sourav108.texttolearn.event;

import java.util.List;
import java.util.Set;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Turns a consumed record into a validated event, in the order PLAN.md requires: parse the
 * envelope, check {@code schemaVersion} against the supported versions, and only then validate the
 * payload against the contract. Both failures are terminal ({@link InvalidEventException}).
 */
@Component
public class EventReader {

  private static final Logger log = LoggerFactory.getLogger(EventReader.class);

  /** Envelope versions this API understands. */
  public static final Set<Integer> SUPPORTED_VERSIONS = Set.of(1);

  private final JsonMapper json;
  private final EventSchemas schemas;

  public EventReader(JsonMapper json, EventSchemas schemas) {
    this.json = json;
    this.schemas = schemas;
  }

  public JsonNode read(ConsumerRecord<String, String> record, String expectedType) {
    JsonNode event;
    try {
      event = record.value() == null ? null : json.readTree(record.value());
    } catch (JacksonException e) {
      event = null;
    }
    if (event == null || !event.isObject()) {
      throw new InvalidEventException("record value is not a JSON object");
    }

    JsonNode version = event.path("schemaVersion");
    if (!version.isIntegralNumber()) {
      throw new InvalidEventException("envelope has no integer schemaVersion");
    }
    if (!SUPPORTED_VERSIONS.contains(version.asInt())) {
      log.error(
          "unknown event schemaVersion: topic={} partition={} offset={} eventId={} type={}"
              + " schemaVersion={} supported={}",
          record.topic(),
          record.partition(),
          record.offset(),
          event.path("eventId").asString(""),
          event.path("type").asString(""),
          version.asInt(),
          SUPPORTED_VERSIONS);
      throw new UnknownSchemaVersionException(
          "schemaVersion "
              + version.asInt()
              + " is not supported (supported: "
              + SUPPORTED_VERSIONS
              + ")");
    }

    String type = event.path("type").asString("");
    if (!expectedType.equals(type)) {
      throw new InvalidEventException("type '" + type + "' on topic " + record.topic());
    }
    List<String> errors = schemas.validate(type, event);
    if (!errors.isEmpty()) {
      throw new InvalidEventException(
          type
              + " violates its contract: "
              + String.join("; ", errors.subList(0, Math.min(5, errors.size()))));
    }
    return event;
  }
}
