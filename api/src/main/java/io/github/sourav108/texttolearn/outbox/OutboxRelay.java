package io.github.sourav108.texttolearn.outbox;

import io.github.sourav108.texttolearn.event.Topics;
import io.github.sourav108.texttolearn.job.JobRepository;
import io.github.sourav108.texttolearn.sse.JobEvent;
import io.github.sourav108.texttolearn.sse.JobEventBus;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Moves outbox rows to Kafka. One run locks a batch ({@code FOR UPDATE SKIP LOCKED}), publishes it,
 * waits for the acknowledgements, and marks the acknowledged rows published, all in one
 * transaction. Rows the broker did not acknowledge stay unpublished and go out on a later run.
 *
 * <p>Delivery is at least once: if the transaction fails after the broker acknowledged a message,
 * the row is published again. Consumers are idempotent.
 *
 * <p>Publishing a {@code course.requested} also moves its job QUEUED → OUTLINING, in the same
 * transaction: QUEUED means "not yet handed to Kafka". The update is conditional, so a job that has
 * already moved on (its outline arrived first) is left alone.
 *
 * <p>Safe with several relays at once (API replicas): row locks keep their batches disjoint.
 */
public class OutboxRelay {

  private final OutboxRepository outbox;
  private final OutboxPublisher publisher;
  private final JobRepository jobs;
  private final JobEventBus bus;
  private final TransactionTemplate tx;
  private final int batchSize;

  public OutboxRelay(
      OutboxRepository outbox,
      OutboxPublisher publisher,
      JobRepository jobs,
      JobEventBus bus,
      TransactionTemplate tx,
      int batchSize) {
    this.outbox = outbox;
    this.publisher = publisher;
    this.jobs = jobs;
    this.bus = bus;
    this.tx = tx;
    this.batchSize = batchSize;
  }

  /** Publishes one batch; returns the number of rows locked (0 when the outbox is empty). */
  public int publishBatch() {
    Integer locked =
        tx.execute(status -> {
          List<OutboxMessage> batch = outbox.lockUnpublished(batchSize);
          if (batch.isEmpty()) {
            return 0;
          }
          Set<Long> acked = new HashSet<>(publisher.publish(batch));
          outbox.markPublished(List.copyOf(acked));
          List<UUID> requested =
              batch.stream()
                  .filter(m -> acked.contains(m.id()))
                  .filter(m -> Topics.COURSE_REQUESTED.equals(m.topic()))
                  .map(OutboxMessage::jobId)
                  .filter(Objects::nonNull)
                  .toList();
          for (UUID jobId : jobs.markOutlining(requested)) {
            bus.publishAfterCommit(new JobEvent.StatusChanged(jobId));
          }
          return batch.size();
        });
    return locked == null ? 0 : locked;
  }

  /** Publishes until the outbox is drained, or a batch had failures; returns rows locked. */
  public int drain() {
    int total = 0;
    int n;
    do {
      n = publishBatch();
      total += n;
    } while (n == batchSize);
    return total;
  }

  public int batchSize() {
    return batchSize;
  }
}
