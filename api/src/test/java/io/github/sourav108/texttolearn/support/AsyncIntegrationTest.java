package io.github.sourav108.texttolearn.support;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.ActiveProfiles;

/**
 * Full application in async mode ({@code ttl.pipeline.mode=async}) with Testcontainers Postgres and
 * Kafka. No worker runs: tests read what the API publishes and play the worker's part by producing
 * its events. All such tests share one cached context.
 */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {"ttl.pipeline.mode=async", "ttl.outbox.poll-interval=PT0.05S"})
@ActiveProfiles("test")
@Import({
  TestcontainersConfig.class,
  KafkaTestConfig.class,
  TestJwtConfig.class,
  RecordingPublisherConfig.class
})
public @interface AsyncIntegrationTest {}
