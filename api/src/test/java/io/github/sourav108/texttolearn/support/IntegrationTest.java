package io.github.sourav108.texttolearn.support;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.ActiveProfiles;

/**
 * Full application on a random port, with Testcontainers Postgres and Kafka (topics from
 * deploy/kafka/topics.txt), locally signed JWTs and the {@link FakeWorker}. No Go worker runs:
 * tests either let the fake worker answer a topic ({@link FakeWorker#serve}) or play the worker's
 * part by producing its events. YouTube is a {@link FakeYouTube}. All such tests share one cached
 * context and one set of containers.
 */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
      "ttl.outbox.poll-interval=PT0.05S",
      "ttl.sse.keep-alive=PT0.5S",
      // Tests call LessonSweeper.sweep() themselves, after ageing the lessons they sweep.
      "ttl.sweeper.interval=PT1H"
    })
@ActiveProfiles("test")
@Import({
  TestcontainersConfig.class,
  KafkaTestConfig.class,
  TestJwtConfig.class,
  RecordingPublisherConfig.class,
  FakeWorkerConfig.class,
  FakeYouTubeConfig.class
})
public @interface IntegrationTest {}
