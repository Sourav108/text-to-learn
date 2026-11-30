package io.github.sourav108.texttolearn.admin;

import io.github.sourav108.texttolearn.event.Topics;
import java.util.Map;

/** One record read from a {@code .dlq} topic, with its headers (last value per key). */
public record DlqRecord(
    String topic,
    int partition,
    long offset,
    String key,
    String value,
    Map<String, String> headers) {

  public DlqRecord {
    headers = Map.copyOf(headers);
  }

  /** The topic the record was dead-lettered from: the DLQ name without {@code .dlq}. */
  public String sourceTopic() {
    return topic.substring(0, topic.length() - Topics.DLQ_SUFFIX.length());
  }

  public String header(String name) {
    return headers.get(name);
  }

  /** Where the record is, for logs, headers and the replay table. */
  public String position() {
    return topic + "/" + partition + "@" + offset;
  }
}
