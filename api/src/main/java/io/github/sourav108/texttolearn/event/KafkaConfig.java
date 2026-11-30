package io.github.sourav108.texttolearn.event;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;

/**
 * Error handling for the API's Kafka listeners.
 *
 * <ul>
 *   <li>{@link InvalidEventException} (including an unknown {@code schemaVersion}): no retry,
 *       straight to {@code <topic>.dlq}; the offset is then committed.
 *   <li>Anything else (e.g. the database is unavailable): retried with exponential backoff, then
 *       dead-lettered.
 * </ul>
 *
 * DLQ records carry the PLAN.md headers {@code error_class}, {@code error_message}, {@code
 * attempts} and {@code first_failed_at}, plus the same provenance headers as the worker's DLQ
 * records ({@code source_topic}, {@code source_partition}, {@code source_offset}), so replay reads
 * one set of headers from every DLQ. Spring's own {@code kafka_dlt-*} headers are kept as well.
 */
@Configuration(proxyBeanMethods = false)
public class KafkaConfig {

  /** Attempts (first try included) for errors that may be transient. */
  static final int MAX_ATTEMPTS = 4;

  @Bean
  DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> template) {
    DeadLetterPublishingRecoverer recoverer =
        new DeadLetterPublishingRecoverer(
            template,
            // Partition -1: the producer picks it (DLQ topics have one partition).
            (record, ex) -> new TopicPartition(Topics.dlq(record.topic()), -1));
    recoverer.setHeadersFunction((record, ex) -> dlqHeaders(record, ex));

    ExponentialBackOff backOff = new ExponentialBackOff(500, 2.0);
    backOff.setMaxAttempts(MAX_ATTEMPTS - 1);
    DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff);
    handler.addNotRetryableExceptions(InvalidEventException.class);
    return handler;
  }

  private static Headers dlqHeaders(ConsumerRecord<?, ?> record, Exception ex) {
    InvalidEventException invalid = find(ex, InvalidEventException.class);
    Throwable cause = invalid != null ? invalid : rootCause(ex);
    String errorClass = invalid != null ? invalid.errorClass() : "PROCESSING_ERROR";
    String message = String.valueOf(cause.getMessage());
    if (message.length() > 2000) {
      message = message.substring(0, 2000);
    }
    RecordHeaders headers = new RecordHeaders();
    headers.add("error_class", bytes(errorClass));
    headers.add("error_message", bytes(message));
    headers.add("attempts", bytes(String.valueOf(invalid != null ? 1 : MAX_ATTEMPTS)));
    headers.add("first_failed_at", bytes(Instant.now().toString()));
    headers.add("consumer", bytes("api"));
    headers.add("source_topic", bytes(record.topic()));
    headers.add("source_partition", bytes(String.valueOf(record.partition())));
    headers.add("source_offset", bytes(String.valueOf(record.offset())));
    return headers;
  }

  private static <T extends Throwable> T find(Throwable t, Class<T> type) {
    for (Throwable c = t; c != null; c = c.getCause()) {
      if (type.isInstance(c)) {
        return type.cast(c);
      }
    }
    return null;
  }

  private static Throwable rootCause(Throwable t) {
    Throwable c = t;
    while (c.getCause() != null && c.getCause() != c) {
      c = c.getCause();
    }
    return c;
  }

  private static byte[] bytes(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }
}
