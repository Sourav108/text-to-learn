package io.github.sourav108.texttolearn.outbox;

import io.github.sourav108.texttolearn.job.JobRepository;
import io.github.sourav108.texttolearn.pipeline.PipelineProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/** Runs the relay on a fixed delay, and deletes old published rows. Async mode only. */
@Component
@ConditionalOnProperty(name = PipelineProperties.MODE, havingValue = "async")
public class OutboxScheduler {

  private static final Logger log = LoggerFactory.getLogger(OutboxScheduler.class);
  private static final int CLEANUP_BATCH = 1000;
  private static final int MAX_CLEANUP_BATCHES = 100;

  private final OutboxRelay relay;
  private final OutboxRepository outbox;
  private final OutboxProperties props;

  public OutboxScheduler(
      OutboxRepository outbox,
      OutboxPublisher publisher,
      JobRepository jobs,
      TransactionTemplate tx,
      OutboxProperties props) {
    this.relay = new OutboxRelay(outbox, publisher, jobs, tx, props.batchSize());
    this.outbox = outbox;
    this.props = props;
  }

  @Scheduled(fixedDelayString = "${ttl.outbox.poll-interval}")
  public void relay() {
    try {
      relay.drain();
    } catch (RuntimeException e) {
      // Database or broker trouble: the rows stay unpublished and the next run retries them.
      log.warn("outbox relay run failed: {}", e.toString());
    }
  }

  @Scheduled(
      initialDelayString = "${ttl.outbox.cleanup-interval}",
      fixedDelayString = "${ttl.outbox.cleanup-interval}")
  public void cleanup() {
    int total = 0;
    for (int i = 0; i < MAX_CLEANUP_BATCHES; i++) {
      int deleted = outbox.deletePublishedBefore(props.retention(), CLEANUP_BATCH);
      total += deleted;
      if (deleted < CLEANUP_BATCH) {
        break;
      }
    }
    if (total > 0) {
      log.info("deleted {} published outbox rows", total);
    }
  }
}
