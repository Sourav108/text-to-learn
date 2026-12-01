package io.github.sourav108.texttolearn.sse;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.connection.SubscriptionListener;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.listener.PatternTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/**
 * Job events across API replicas over Redis pub/sub (PLAN.md, SSE fan-out).
 *
 * <p>The replica that commits a change delivers the event to its own streams, then {@code PUBLISH
 * job:{id}}. Every replica subscribes to {@code job:*} and delivers what other replicas published
 * to its own streams; a replica ignores its own messages (it already delivered them).
 *
 * <p><b>Redis is optional</b>, as for rate limiting. Publishing runs on its own thread (never on
 * the Kafka listener that committed the change) and drops an event when Redis is down or the queue
 * is full ({@code ttl.sse.fanout.dropped}). The subscription starts in the background and is
 * retried while Redis is down, so the API starts without Redis; when it is (re-)established, every
 * local stream re-reads its job, since events published in between are lost. Streams also re-read
 * their job every {@code ttl.sse.resync} while idle. A lost event therefore delays a client, by at
 * most {@code resync} plus one keep-alive, but never leaves it with wrong state: an event is only a
 * hint to re-read Postgres.
 */
@Component
@ConditionalOnProperty(name = "ttl.sse.redis-fanout", havingValue = "true", matchIfMissing = true)
public final class RedisJobEventRelay
    implements SmartLifecycle, MessageListener, SubscriptionListener {

  static final String PREFIX = "job:";
  private static final Logger log = LoggerFactory.getLogger(RedisJobEventRelay.class);
  private static final int QUEUE_CAPACITY = 10_000;

  /** The wire format. {@code origin} is the publishing replica's id. */
  record Wire(
      String origin,
      String type,
      UUID jobId,
      UUID lessonId,
      String status,
      Integer totalLessons,
      Integer doneLessons,
      Integer failedLessons) {}

  private final JobEventBus bus;
  private final StringRedisTemplate redis;
  private final JsonMapper json;
  private final RedisMessageListenerContainer container;
  // Subscribes and recovers. Scheduled, so the container schedules its retries here instead of
  // sleeping and recursing on the calling thread; virtual, so it never holds the JVM up. Lives as
  // long as the bean (start/stop may repeat).
  private final ScheduledExecutorService subscriber =
      Executors.newSingleThreadScheduledExecutor(
          Thread.ofVirtual().name("job-event-subscriber").factory());
  private final String origin = UUID.randomUUID().toString();
  private final BlockingQueue<JobEvent> outbound = new ArrayBlockingQueue<>(QUEUE_CAPACITY);
  private final Counter published;
  private final Counter received;
  private final Counter dropped;
  private volatile Thread publisher;
  private volatile boolean running;

  public RedisJobEventRelay(
      JobEventBus bus,
      StringRedisTemplate redis,
      RedisConnectionFactory connections,
      JsonMapper json,
      MeterRegistry meters) {
    this.bus = bus;
    this.redis = redis;
    this.json = json;
    this.container = new RedisMessageListenerContainer();
    container.setConnectionFactory(connections);
    container.addMessageListener(this, new PatternTopic(PREFIX + "*"));
    container.setRecoveryInterval(2_000);
    // In order, on the subscription's thread (delivery only enqueues): the default executor runs
    // each message on a thread of its own, which could reorder a job's lesson counters.
    container.setTaskExecutor(Runnable::run);
    container.setSubscriptionExecutor(subscriber);
    container.afterPropertiesSet();
    this.published =
        Counter.builder("ttl.sse.fanout.published")
            .description("Job events published to the other API replicas")
            .register(meters);
    this.received =
        Counter.builder("ttl.sse.fanout.received")
            .description("Job events received from other API replicas")
            .register(meters);
    this.dropped =
        Counter.builder("ttl.sse.fanout.dropped")
            .description("Job events not published (Redis unavailable or queue full)")
            .register(meters);
  }

  /** This replica's id, sent with every message it publishes. */
  String origin() {
    return origin;
  }

  private void enqueue(JobEvent event) {
    if (event instanceof JobEvent.Resync) {
      return; // local only
    }
    if (!running || !outbound.offer(event)) {
      dropped.increment();
    }
  }

  private void publishLoop() {
    while (running || !outbound.isEmpty()) {
      JobEvent event;
      try {
        event = outbound.poll(500, TimeUnit.MILLISECONDS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      }
      if (event == null) {
        continue;
      }
      try {
        redis.convertAndSend(PREFIX + event.jobId(), json.writeValueAsString(toWire(event)));
        published.increment();
      } catch (RuntimeException e) {
        dropped.increment();
        log.warn("job event not published to Redis job={}: {}", event.jobId(), e.toString());
      }
    }
  }

  private Wire toWire(JobEvent event) {
    return switch (event) {
      case JobEvent.StatusChanged s ->
          new Wire(origin, "status", s.jobId(), null, null, null, null, null);
      case JobEvent.LessonFinished l ->
          new Wire(
              origin,
              "lesson",
              l.jobId(),
              l.lessonId(),
              l.status(),
              l.totalLessons(),
              l.doneLessons(),
              l.failedLessons());
      case JobEvent.Resync r -> throw new IllegalArgumentException("Resync is local only");
    };
  }

  /** Never throws: this runs on the Redis client's pub/sub thread. */
  @Override
  public void onMessage(Message message, byte[] pattern) {
    try {
      handle(message);
    } catch (RuntimeException e) {
      log.warn("job event from Redis not handled: {}", e.toString());
    }
  }

  private void handle(Message message) {
    Wire wire;
    try {
      wire = json.readValue(new String(message.getBody(), StandardCharsets.UTF_8), Wire.class);
    } catch (RuntimeException e) {
      log.warn("unreadable job event on {}: {}", new String(message.getChannel()), e.toString());
      return;
    }
    if (origin.equals(wire.origin()) || wire.jobId() == null) {
      return;
    }
    if (wire.type() == null) {
      bus.deliver(new JobEvent.Resync(wire.jobId())); // unknown shape: re-reading is always safe
      return;
    }
    if ("lesson".equals(wire.type())
        && (wire.lessonId() == null
            || wire.status() == null
            || wire.totalLessons() == null
            || wire.doneLessons() == null
            || wire.failedLessons() == null)) {
      bus.deliver(new JobEvent.Resync(wire.jobId())); // incomplete: re-read instead
      return;
    }
    JobEvent event =
        switch (wire.type()) {
          case "status" -> new JobEvent.StatusChanged(wire.jobId());
          case "lesson" ->
              new JobEvent.LessonFinished(
                  wire.jobId(),
                  wire.lessonId(),
                  wire.status(),
                  wire.totalLessons(),
                  wire.doneLessons(),
                  wire.failedLessons());
          // Unknown (a newer replica during a rolling update): re-reading is always safe.
          default -> new JobEvent.Resync(wire.jobId());
        };
    received.increment();
    bus.deliver(event);
  }

  @Override
  public void onPatternSubscribed(byte[] pattern, long count) {
    log.info("subscribed to job events from other replicas ({})", new String(pattern));
    bus.resyncAll();
  }

  @Override
  public synchronized void start() {
    if (running) {
      return;
    }
    running = true;
    bus.setRelay(this::enqueue);
    publisher = Thread.ofVirtual().name("job-event-relay").start(this::publishLoop);
    // In the background, never on the thread starting the application: Redis may be down.
    subscriber.execute(this::startSubscription);
  }

  /**
   * Starts the subscription, retrying every few seconds while Redis is unreachable: the container
   * recovers a subscription it once had, but a first connection that fails makes {@code start()}
   * throw and is not retried.
   */
  private void startSubscription() {
    if (!running) {
      return;
    }
    try {
      container.start();
    } catch (RuntimeException e) {
      log.warn("not subscribed to job events from other replicas, retrying: {}", e.toString());
      try {
        container.stop();
      } catch (RuntimeException ignored) {
        // already stopped
      }
      if (running) {
        subscriber.schedule(this::startSubscription, 5, TimeUnit.SECONDS);
      }
    }
  }

  /**
   * Starts before and stops after the Kafka listener containers ({@code Integer.MAX_VALUE - 100}),
   * so events committed by a listener during shutdown still reach the other replicas.
   */
  @Override
  public int getPhase() {
    return Integer.MAX_VALUE - 200;
  }

  @Override
  public synchronized void stop() {
    if (!running) {
      return;
    }
    running = false;
    bus.setRelay(event -> {});
    container.stop();
    Thread t = publisher;
    if (t != null) {
      try {
        t.join(2_000);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  @Override
  public boolean isRunning() {
    return running;
  }
}
