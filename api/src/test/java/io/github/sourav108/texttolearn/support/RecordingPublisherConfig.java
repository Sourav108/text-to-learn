package io.github.sourav108.texttolearn.support;

import io.github.sourav108.texttolearn.outbox.KafkaOutboxPublisher;
import io.github.sourav108.texttolearn.outbox.OutboxMessage;
import io.github.sourav108.texttolearn.outbox.OutboxPublisher;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;

/**
 * Wraps the real Kafka publisher and counts how often each outbox row was sent, so tests can check
 * that concurrent relays never publish a row twice.
 */
@TestConfiguration(proxyBeanMethods = false)
public class RecordingPublisherConfig {

  @Bean
  @Primary
  RecordingPublisher recordingPublisher(KafkaOutboxPublisher kafka) {
    return new RecordingPublisher(kafka);
  }

  /** Counts sends per outbox id. */
  public static class RecordingPublisher implements OutboxPublisher {
    private final OutboxPublisher delegate;
    private final Map<Long, AtomicInteger> sends = new ConcurrentHashMap<>();

    RecordingPublisher(OutboxPublisher delegate) {
      this.delegate = delegate;
    }

    @Override
    public List<Long> publish(List<OutboxMessage> batch) {
      batch.forEach(m -> sends.computeIfAbsent(m.id(), k -> new AtomicInteger()).incrementAndGet());
      return delegate.publish(batch);
    }

    public int sendsOf(long id) {
      AtomicInteger n = sends.get(id);
      return n == null ? 0 : n.get();
    }
  }
}
