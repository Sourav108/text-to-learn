package io.github.sourav108.texttolearn.sse;

import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * In-process fan-out of job events to the SSE streams connected to this API instance (Milestone 2
 * runs one replica; Milestone 4 adds Redis pub/sub across replicas, see PLAN.md).
 *
 * <p>Events are delivered only after the publishing transaction commits, so a stream never sees a
 * change that was rolled back, and a snapshot it then reads from Postgres already contains it.
 * Delivery must not block the publisher (a Kafka listener thread): subscribers only enqueue.
 */
@Component
public class JobEventBus {

  private static final Logger log = LoggerFactory.getLogger(JobEventBus.class);

  /** Receives events for one job. Must return quickly and never throw. */
  @FunctionalInterface
  public interface Subscriber {
    void onEvent(JobEvent event);
  }

  /** Ends a subscription. */
  @FunctionalInterface
  public interface Subscription extends AutoCloseable {
    @Override
    void close();
  }

  private final ConcurrentMap<UUID, Set<Subscriber>> subscribers = new ConcurrentHashMap<>();

  public Subscription subscribe(UUID jobId, Subscriber subscriber) {
    subscribers.computeIfAbsent(jobId, k -> ConcurrentHashMap.newKeySet()).add(subscriber);
    return () ->
        subscribers.computeIfPresent(
            jobId,
            (k, set) -> {
              set.remove(subscriber);
              return set.isEmpty() ? null : set;
            });
  }

  /**
   * Publishes {@code event} once the current transaction commits (never if it rolls back), or at
   * once when no transaction is active.
   */
  public void publishAfterCommit(JobEvent event) {
    if (TransactionSynchronizationManager.isSynchronizationActive()) {
      TransactionSynchronizationManager.registerSynchronization(
          new TransactionSynchronization() {
            @Override
            public void afterCommit() {
              publish(event);
            }
          });
    } else {
      publish(event);
    }
  }

  void publish(JobEvent event) {
    Set<Subscriber> set = subscribers.get(event.jobId());
    if (set == null) {
      return;
    }
    for (Subscriber s : set) {
      try {
        s.onEvent(event);
      } catch (RuntimeException e) {
        log.warn("job event subscriber failed job={}: {}", event.jobId(), e.toString());
      }
    }
  }

  /** Number of subscribers following {@code jobId} (for tests). */
  public int subscriberCount(UUID jobId) {
    Set<Subscriber> set = subscribers.get(jobId);
    return set == null ? 0 : set.size();
  }
}
