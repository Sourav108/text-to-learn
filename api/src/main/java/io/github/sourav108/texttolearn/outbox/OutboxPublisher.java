package io.github.sourav108.texttolearn.outbox;

import java.util.List;

/** Sends outbox rows to the broker. */
public interface OutboxPublisher {

  /**
   * Sends every message and waits for the broker's acknowledgements.
   *
   * @return ids of the messages the broker acknowledged; the others stay unpublished and are
   *     retried by a later relay run
   */
  List<Long> publish(List<OutboxMessage> batch);
}
