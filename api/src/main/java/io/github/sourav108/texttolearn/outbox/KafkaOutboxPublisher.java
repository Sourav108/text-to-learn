package io.github.sourav108.texttolearn.outbox;

import io.github.sourav108.texttolearn.pipeline.PipelineProperties;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

/** Publishes with the idempotent producer (acks=all), all messages of a batch in flight at once. */
@Component
@ConditionalOnProperty(name = PipelineProperties.MODE, havingValue = "async")
public class KafkaOutboxPublisher implements OutboxPublisher {

  private static final Logger log = LoggerFactory.getLogger(KafkaOutboxPublisher.class);

  private final KafkaTemplate<String, String> kafka;
  private final OutboxProperties props;

  public KafkaOutboxPublisher(KafkaTemplate<String, String> kafka, OutboxProperties props) {
    this.kafka = kafka;
    this.props = props;
  }

  @Override
  public List<Long> publish(List<OutboxMessage> batch) {
    List<CompletableFuture<SendResult<String, String>>> sends = new ArrayList<>(batch.size());
    for (OutboxMessage m : batch) {
      ProducerRecord<String, String> record = new ProducerRecord<>(m.topic(), m.key(), m.payload());
      m.headers().forEach((k, v) -> record.headers().add(k, v.getBytes(StandardCharsets.UTF_8)));
      sends.add(kafka.send(record));
    }

    long deadline = System.nanoTime() + props.sendTimeout().toNanos();
    List<Long> acked = new ArrayList<>(batch.size());
    for (int i = 0; i < batch.size(); i++) {
      OutboxMessage m = batch.get(i);
      try {
        sends.get(i).get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
        acked.add(m.id());
      } catch (ExecutionException | TimeoutException e) {
        log.warn("outbox publish failed id={} topic={}: {}", m.id(), m.topic(), e.toString());
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        break;
      }
    }
    return acked;
  }
}
