package io.github.sourav108.texttolearn.admin;

import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/** The {@code dlq_replays} table: which DLQ records have been re-published. */
@Repository
public class DlqReplayRepository {

  private final JdbcClient jdbc;

  public DlqReplayRepository(JdbcClient jdbc) {
    this.jdbc = jdbc;
  }

  public boolean replayed(DlqRecord r) {
    return jdbc.sql(
            """
            SELECT EXISTS (SELECT 1 FROM dlq_replays
                           WHERE dlq_topic = :t AND dlq_partition = :p AND dlq_offset = :o)
            """)
        .param("t", r.topic())
        .param("p", r.partition())
        .param("o", r.offset())
        .query(Boolean.class)
        .single();
  }

  /**
   * Serialises replays of one event until the transaction ends, so two DLQ records of the same
   * event (it failed again after a replay) cannot both pass the attempt bound at once.
   */
  public void lockEvent(UUID eventId) {
    jdbc.sql("SELECT pg_advisory_xact_lock(hashtextextended(:e, 0))")
        .param("e", eventId.toString())
        .query((rs, i) -> 1)
        .list();
  }

  /** How often the event has been re-published by replay, whichever DLQ record it came from. */
  public int replaysOf(UUID eventId) {
    return jdbc.sql("SELECT count(*) FROM dlq_replays WHERE event_id = :e")
        .param("e", eventId)
        .query(Integer.class)
        .single();
  }

  /**
   * Records that {@code r} was re-published as outbox row {@code outboxId}.
   *
   * @return false if another call recorded it first (the caller must roll back)
   */
  public boolean record(DlqRecord r, UUID eventId, UUID jobId, String replayedBy, long outboxId) {
    return jdbc.sql(
                """
                INSERT INTO dlq_replays (dlq_topic, dlq_partition, dlq_offset, event_id,
                                         source_topic, job_id, replayed_by, outbox_id)
                VALUES (:t, :p, :o, :event, :source, :job, :by, :outbox)
                ON CONFLICT DO NOTHING
                """)
            .param("t", r.topic())
            .param("p", r.partition())
            .param("o", r.offset())
            .param("event", eventId)
            .param("source", r.sourceTopic())
            .param("job", jobId)
            .param("by", replayedBy)
            .param("outbox", outboxId)
            .update()
        == 1;
  }
}
