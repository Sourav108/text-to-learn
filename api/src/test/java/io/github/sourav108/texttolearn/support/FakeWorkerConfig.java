package io.github.sourav108.texttolearn.support;

import io.github.sourav108.texttolearn.event.EventSchemas;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.testcontainers.kafka.KafkaContainer;
import tools.jackson.databind.json.JsonMapper;

/** Runs a {@link FakeWorker} against the test Kafka. */
@TestConfiguration(proxyBeanMethods = false)
public class FakeWorkerConfig {

  @Bean(destroyMethod = "close")
  FakeWorker fakeWorker(
      KafkaContainer kafka,
      KafkaTestConfig.DeclaredTopics topics,
      JsonMapper json,
      EventSchemas schemas) {
    return new FakeWorker(kafka.getBootstrapServers(), json, schemas);
  }
}
