package io.github.sourav108.texttolearn.support;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Real Kafka (same image as deploy/compose) with auto-creation off, and the topics from
 * deploy/kafka/topics.txt, the same declaration compose and k8s use. Topics exist before any
 * listener container starts.
 */
@TestConfiguration(proxyBeanMethods = false)
public class KafkaTestConfig {

  @Bean
  @ServiceConnection
  KafkaContainer kafka() {
    return new KafkaContainer("apache/kafka:4.3.2")
        .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false");
  }

  /** Marker bean: topics are created when it is. */
  public record DeclaredTopics(List<String> names) {}

  @Bean
  DeclaredTopics declaredTopics(KafkaContainer kafka) throws IOException {
    List<NewTopic> topics = new ArrayList<>();
    for (String line : Files.readAllLines(Path.of(System.getProperty("topics.file")))) {
      String l = line.replaceAll("#.*", "").strip();
      if (l.isEmpty()) {
        continue;
      }
      String[] f = l.split("\\s+");
      topics.add(
          new NewTopic(f[0], Integer.parseInt(f[1]), (short) 1)
              .configs(Map.of("retention.ms", f[2], "cleanup.policy", f[3])));
    }
    try (Admin admin =
        Admin.create(
            Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
      admin.createTopics(topics).all().get();
    } catch (ExecutionException e) {
      throw new IllegalStateException("creating topics from topics.txt", e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
    return new DeclaredTopics(topics.stream().map(NewTopic::name).toList());
  }

  @Bean
  KafkaTestClient kafkaTestClient(KafkaContainer kafka, DeclaredTopics topics) {
    return new KafkaTestClient(kafka.getBootstrapServers());
  }
}
