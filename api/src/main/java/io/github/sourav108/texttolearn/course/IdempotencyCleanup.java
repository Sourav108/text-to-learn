package io.github.sourav108.texttolearn.course;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Deletes expired Idempotency-Keys in batches. Safe on several API replicas at once: each batch is
 * an independent DELETE, and replicas deleting the same rows just find fewer.
 */
@Component
public class IdempotencyCleanup {

  private static final Logger log = LoggerFactory.getLogger(IdempotencyCleanup.class);

  /** Bounds one run, so a large backlog is cleared over several runs, not one long loop. */
  private static final int MAX_BATCHES_PER_RUN = 100;

  private final IdempotencyRepository repository;
  private final IdempotencyProperties props;

  public IdempotencyCleanup(IdempotencyRepository repository, IdempotencyProperties props) {
    this.repository = repository;
    this.props = props;
  }

  @Scheduled(
      initialDelayString = "${ttl.idempotency.cleanup-interval}",
      fixedDelayString = "${ttl.idempotency.cleanup-interval}")
  public int run() {
    int total = 0;
    for (int i = 0; i < MAX_BATCHES_PER_RUN; i++) {
      int deleted = repository.deleteExpired(props.ttl(), props.cleanupBatchSize());
      total += deleted;
      if (deleted < props.cleanupBatchSize()) {
        break;
      }
    }
    if (total > 0) {
      log.info("deleted {} expired idempotency keys", total);
    }
    return total;
  }
}
