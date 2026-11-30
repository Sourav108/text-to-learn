package io.github.sourav108.texttolearn.outbox;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/** The transactional outbox table. */
@Repository
public class OutboxRepository {

  private static final TypeReference<Map<String, String>> HEADERS = new TypeReference<>() {};

  private final JdbcClient jdbc;
  private final JsonMapper json;

  public OutboxRepository(JdbcClient jdbc, JsonMapper json) {
    this.jdbc = jdbc;
    this.json = json;
  }

  /**
   * Adds an event to the outbox. Call inside the transaction that makes the change it announces.
   */
  public void enqueue(String topic, String key, ObjectNode event) {
    enqueue(topic, key, event, Map.of());
  }

  /**
   * Adds an event with Kafka headers to the outbox (same transaction rule).
   *
   * @return the outbox row id
   */
  public long enqueue(String topic, String key, ObjectNode event, Map<String, String> headers) {
    return jdbc.sql(
            """
            INSERT INTO outbox (topic, msg_key, payload, headers)
            VALUES (:topic, :key, CAST(:payload AS jsonb), CAST(:headers AS jsonb))
            RETURNING id
            """)
        .param("topic", topic)
        .param("key", key)
        .param("payload", json.writeValueAsString(event))
        .param("headers", json.writeValueAsString(headers))
        .query(Long.class)
        .single();
  }

  /**
   * Locks up to {@code limit} unpublished rows, oldest first, until the transaction ends. Rows
   * another relay holds are skipped, so concurrent relays never get the same row.
   */
  public List<OutboxMessage> lockUnpublished(int limit) {
    return jdbc.sql(
            """
            SELECT id, topic, msg_key, payload::text AS payload, headers::text AS headers,
                   payload ->> 'jobId' AS job_id
            FROM outbox
            WHERE published_at IS NULL
            ORDER BY id
            LIMIT :limit
            FOR UPDATE SKIP LOCKED
            """)
        .param("limit", limit)
        .query((rs, i) -> {
          String jobId = rs.getString("job_id");
          return new OutboxMessage(
              rs.getLong("id"),
              rs.getString("topic"),
              rs.getString("msg_key"),
              rs.getString("payload"),
              json.readValue(rs.getString("headers"), HEADERS),
              jobId == null ? null : UUID.fromString(jobId));
        })
        .list();
  }

  public void markPublished(List<Long> ids) {
    if (ids.isEmpty()) {
      return;
    }
    jdbc.sql("UPDATE outbox SET published_at = now() WHERE id IN (:ids)")
        .param("ids", ids)
        .update();
  }

  /** Deletes up to {@code limit} rows published more than {@code retention} ago. */
  public int deletePublishedBefore(Duration retention, int limit) {
    return jdbc.sql(
            """
            DELETE FROM outbox WHERE id IN (
                SELECT id FROM outbox
                WHERE published_at < now() - make_interval(secs => :seconds)
                LIMIT :limit)
            """)
        .param("seconds", retention.toSeconds())
        .param("limit", limit)
        .update();
  }
}
