package io.github.sourav108.texttolearn.sse;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sourav108.texttolearn.support.Await;
import io.github.sourav108.texttolearn.support.IntegrationTest;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.testcontainers.containers.GenericContainer;
import tools.jackson.databind.json.JsonMapper;

/**
 * Job events reach the streams on every API replica through Redis. The application context is
 * replica A; the test builds a second bus and relay on the same Redis as replica B.
 */
@IntegrationTest
class RedisFanoutIT {

  @Autowired private JobEventBus busA;
  @Autowired private RedisJobEventRelay relayA;
  @Autowired private StringRedisTemplate redis;
  @Autowired private RedisConnectionFactory connections;
  @Autowired private JsonMapper json;

  @Autowired
  @Qualifier("redis")
  private GenericContainer<?> redisContainer;

  private JobEventBus busB;
  private RedisJobEventRelay relayB;
  private final AtomicInteger resyncsB = new AtomicInteger();

  @BeforeEach
  void startReplicaB() {
    busB = new JobEventBus();
    relayB = new RedisJobEventRelay(busB, redis, connections, json, new SimpleMeterRegistry());
    // Its subscription is confirmed asynchronously; a resync of every local stream marks it.
    UUID probe = UUID.randomUUID();
    busB.subscribe(
        probe,
        e -> {
          if (e instanceof JobEvent.Resync) {
            resyncsB.incrementAndGet();
          }
        });
    relayB.start();
    Await.until("replica B subscribed", () -> resyncsB.get() > 0);
  }

  @AfterEach
  void stopReplicaB() {
    relayB.stop();
  }

  @Test
  void anEventCommittedOnOneReplicaReachesStreamsOnTheOtherOnce() {
    UUID job = UUID.randomUUID();
    UUID lesson = UUID.randomUUID();
    List<JobEvent> onA = new CopyOnWriteArrayList<>();
    List<JobEvent> onB = new CopyOnWriteArrayList<>();
    busA.subscribe(job, onA::add);
    busB.subscribe(job, onB::add);

    busA.publishAfterCommit(new JobEvent.LessonFinished(job, lesson, "SUCCEEDED", 9, 4, 1));
    busA.publishAfterCommit(new JobEvent.StatusChanged(job));

    Await.until("both events on replica B", () -> onB.size() == 2);
    assertThat(onB)
        .containsExactly(
            new JobEvent.LessonFinished(job, lesson, "SUCCEEDED", 9, 4, 1),
            new JobEvent.StatusChanged(job));
    // Replica A delivered locally and ignored its own message coming back from Redis.
    sleepPastDelivery();
    assertThat(onA).hasSize(2);
    assertThat(onB).hasSize(2);
  }

  @Test
  void eventsFlowBothWays() {
    UUID job = UUID.randomUUID();
    List<JobEvent> onA = new CopyOnWriteArrayList<>();
    busA.subscribe(job, onA::add);

    busB.publishAfterCommit(new JobEvent.StatusChanged(job));

    Await.until("event from replica B on replica A", () -> onA.size() == 1);
    assertThat(onA).containsExactly(new JobEvent.StatusChanged(job));
  }

  @Test
  void aMessageOfAnUnknownTypeMakesStreamsReRead() {
    UUID job = UUID.randomUUID();
    List<JobEvent> onB = new CopyOnWriteArrayList<>();
    busB.subscribe(job, onB::add);

    redis.convertAndSend(
        RedisJobEventRelay.PREFIX + job,
        "{\"origin\":\"a-newer-replica\",\"type\":\"lesson.revised\",\"jobId\":\"" + job + "\"}");
    redis.convertAndSend(RedisJobEventRelay.PREFIX + job, "not json");

    Await.until("resync on replica B", () -> onB.size() == 1);
    assertThat(onB).containsExactly(new JobEvent.Resync(job));
    assertThat(relayA.origin()).isNotEqualTo(relayB.origin());
  }

  private static void sleepPastDelivery() {
    try {
      Thread.sleep(Duration.ofMillis(300));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  @Test
  void streamsReReadTheirJobWhenTheSubscriptionComesBack() {
    UUID job = UUID.randomUUID();
    List<JobEvent> onB = new CopyOnWriteArrayList<>();
    busB.subscribe(job, onB::add);
    int before = resyncsB.get();

    // Drop every pub/sub connection: events published meanwhile would be lost, so on
    // resubscribing every stream re-reads its job.
    try {
      redis.execute(
          (org.springframework.data.redis.core.RedisCallback<Object>)
              c -> c.execute("CLIENT", "KILL".getBytes(), "TYPE".getBytes(), "pubsub".getBytes()));
    } catch (org.springframework.data.redis.RedisSystemException e) {
      // The kill ran; generic execute cannot parse its integer reply.
    }

    Await.until("replica B resubscribed", () -> resyncsB.get() > before);
    assertThat(onB).contains(new JobEvent.Resync(job));
  }

  @Test
  void aReplicaStartedWhileRedisIsDownSubscribesOnceItIsBack() {
    JobEventBus busC = new JobEventBus();
    RedisJobEventRelay relayC =
        new RedisJobEventRelay(busC, redis, connections, json, new SimpleMeterRegistry());
    UUID job = UUID.randomUUID();
    List<JobEvent> onC = new CopyOnWriteArrayList<>();
    busC.subscribe(job, onC::add);
    var docker = redisContainer.getDockerClient();
    docker.pauseContainerCmd(redisContainer.getContainerId()).exec();
    try {
      relayC.start(); // returns at once; the first subscription fails
      sleep(Duration.ofSeconds(3));
    } finally {
      docker.unpauseContainerCmd(redisContainer.getContainerId()).exec();
    }
    try {
      Await.until("replica C subscribed", () -> onC.contains(new JobEvent.Resync(job)));
      busA.publishAfterCommit(new JobEvent.StatusChanged(job));
      Await.until("event on replica C", () -> onC.contains(new JobEvent.StatusChanged(job)));
    } finally {
      relayC.stop();
    }
  }

  private static void sleep(Duration d) {
    try {
      Thread.sleep(d);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
