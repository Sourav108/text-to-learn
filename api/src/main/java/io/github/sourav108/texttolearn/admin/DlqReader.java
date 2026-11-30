package io.github.sourav108.texttolearn.admin;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.stereotype.Component;

/**
 * Reads DLQ topics from the beginning up to their end offsets at the time of the call. It uses no
 * consumer group and commits nothing: reading never changes what a later read sees.
 */
@Component
public class DlqReader {

  private static final Duration POLL = Duration.ofMillis(200);
  private static final Duration READ_TIMEOUT = Duration.ofSeconds(30);

  private final ConsumerFactory<String, String> factory;

  public DlqReader(ConsumerFactory<String, String> factory) {
    this.factory = factory;
  }

  /**
   * The matching records (at most {@code limit}, oldest first per partition), and the count read.
   */
  public record Scan(List<DlqRecord> records, int scanned, boolean truncated) {
    public Scan {
      records = List.copyOf(records);
    }
  }

  public Scan read(List<String> topics, Predicate<DlqRecord> match, int limit) {
    Map<String, Object> props = new HashMap<>(factory.getConfigurationProperties());
    props.remove(ConsumerConfig.GROUP_ID_CONFIG);
    props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
    props.put(ConsumerConfig.CLIENT_ID_CONFIG, "ttl-api-dlq-reader");
    List<DlqRecord> found = new ArrayList<>();
    int scanned = 0;
    boolean truncated = false;
    try (KafkaConsumer<String, String> consumer =
        new KafkaConsumer<>(props, new StringDeserializer(), new StringDeserializer())) {
      List<TopicPartition> partitions = new ArrayList<>();
      for (String topic : topics) {
        consumer
            .partitionsFor(topic)
            .forEach(i -> partitions.add(new TopicPartition(topic, i.partition())));
      }
      Map<TopicPartition, Long> end = consumer.endOffsets(partitions);
      List<TopicPartition> toRead =
          partitions.stream().filter(tp -> end.getOrDefault(tp, 0L) > 0).toList();
      consumer.assign(toRead);
      consumer.seekToBeginning(toRead);
      long deadline = System.nanoTime() + READ_TIMEOUT.toNanos();
      while (!done(consumer, toRead, end)) {
        if (System.nanoTime() > deadline) {
          throw new IllegalStateException("timed out reading " + topics);
        }
        for (ConsumerRecord<String, String> r : consumer.poll(POLL)) {
          TopicPartition tp = new TopicPartition(r.topic(), r.partition());
          if (r.offset() >= end.get(tp)) {
            continue; // arrived after this call started
          }
          scanned++;
          DlqRecord record =
              new DlqRecord(r.topic(), r.partition(), r.offset(), r.key(), r.value(), headers(r));
          if (match.test(record)) {
            if (found.size() < limit) {
              found.add(record);
            } else {
              truncated = true;
            }
          }
        }
      }
    }
    return new Scan(found, scanned, truncated);
  }

  private static boolean done(
      KafkaConsumer<?, ?> consumer,
      List<TopicPartition> partitions,
      Map<TopicPartition, Long> end) {
    for (TopicPartition tp : partitions) {
      if (consumer.position(tp) < end.get(tp)) {
        return false;
      }
    }
    return true;
  }

  private static Map<String, String> headers(ConsumerRecord<?, ?> r) {
    Map<String, String> out = new HashMap<>();
    for (Header h : r.headers()) {
      out.put(h.key(), h.value() == null ? "" : new String(h.value(), StandardCharsets.UTF_8));
    }
    return out;
  }
}
