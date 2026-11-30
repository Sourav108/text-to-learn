package io.github.sourav108.texttolearn.support;

import io.github.sourav108.texttolearn.event.EventSchemas;
import io.github.sourav108.texttolearn.event.Topics;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * Plays the Go worker in API tests: consumes {@code course.requested} and {@code lesson.requested}
 * and answers with {@code course.outlined} and {@code lesson.completed}, built like the real
 * worker's (the smallest course the constraints allow: 3 modules × 3 lessons, with placeholder
 * content). Every event it sends is first checked against contracts/events.
 *
 * <p>It only answers topics a test asked for with {@link #serve}, so tests that produce worker
 * events by hand (and the other tests sharing the Kafka) are left alone. Per topic, tests can fail
 * the outline, fail lessons, hold lesson results back until released, or send every result twice.
 */
public final class FakeWorker implements AutoCloseable {

  private static final int MAX_TOPIC_IN_TITLE = 60;

  /** What a test asked for one normalised topic. */
  private static final class Plan {
    final AtomicInteger outlineCalls = new AtomicInteger();
    final AtomicInteger lessonCalls = new AtomicInteger();
    volatile boolean failNextOutline;
    final Set<String> failingLessons = ConcurrentHashMap.newKeySet();
    volatile boolean failAllLessons;
    volatile boolean hold;
    volatile boolean duplicate;
    final Deque<ProducerRecord<String, String>> held = new ArrayDeque<>();
  }

  private final JsonMapper json;
  private final EventSchemas schemas;
  private final KafkaProducer<String, String> producer;
  private final KafkaConsumer<String, String> consumer;
  private final Thread thread;
  private final Map<String, Plan> plans = new ConcurrentHashMap<>();
  private final Map<String, String> topicOfCourse = new ConcurrentHashMap<>();
  private volatile boolean running = true;

  public FakeWorker(String bootstrap, JsonMapper json, EventSchemas schemas) {
    this.json = json;
    this.schemas = schemas;
    Properties p = new Properties();
    p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    this.producer = new KafkaProducer<>(p);
    Properties c = new Properties();
    c.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    c.put(ConsumerConfig.GROUP_ID_CONFIG, "fake-worker-" + UUID.randomUUID());
    c.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    c.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
    c.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
    this.consumer = new KafkaConsumer<>(c);
    consumer.subscribe(List.of(Topics.COURSE_REQUESTED, Topics.LESSON_REQUESTED));
    this.thread = Thread.ofPlatform().daemon().name("fake-worker").start(this::loop);
  }

  // ---- what tests ask for -------------------------------------------------------------------

  /** Answer this normalised topic's outline and lessons from now on. */
  public void serve(String topicNorm) {
    plans.computeIfAbsent(topicNorm, k -> new Plan());
  }

  /** The next outline for the topic fails (PROVIDER_ERROR). */
  public void failNextOutline(String topicNorm) {
    plan(topicNorm).failNextOutline = true;
  }

  /** Lessons whose position matches fail, e.g. {@code "1.2"} for module 1, lesson 2. */
  public void failLessons(String topicNorm, String... positions) {
    plan(topicNorm).failingLessons.addAll(List.of(positions));
  }

  public void failAllLessons(String topicNorm) {
    plan(topicNorm).failAllLessons = true;
  }

  /** Hold lesson results back until {@link #release}. */
  public void hold(String topicNorm) {
    plan(topicNorm).hold = true;
  }

  /** Sends up to {@code n} held lesson results, oldest first; returns how many were sent. */
  public int release(String topicNorm, int n) {
    Plan plan = plan(topicNorm);
    int sent = 0;
    while (sent < n) {
      ProducerRecord<String, String> next;
      synchronized (plan.held) {
        next = plan.held.pollFirst();
      }
      if (next == null) {
        break;
      }
      send(next);
      sent++;
    }
    return sent;
  }

  /** Lesson results currently held back for the topic. */
  public int heldCount(String topicNorm) {
    Plan plan = plan(topicNorm);
    synchronized (plan.held) {
      return plan.held.size();
    }
  }

  /** Send every lesson result twice (a redelivery after a lost commit). */
  public void duplicateResults(String topicNorm) {
    plan(topicNorm).duplicate = true;
  }

  public int outlineCalls(String topicNorm) {
    Plan plan = plans.get(topicNorm);
    return plan == null ? 0 : plan.outlineCalls.get();
  }

  public int lessonCalls(String topicNorm) {
    Plan plan = plans.get(topicNorm);
    return plan == null ? 0 : plan.lessonCalls.get();
  }

  private Plan plan(String topicNorm) {
    Plan plan = plans.get(topicNorm);
    if (plan == null) {
      throw new IllegalStateException("call serve(\"" + topicNorm + "\") first");
    }
    return plan;
  }

  // ---- the worker ---------------------------------------------------------------------------

  private void loop() {
    try {
      while (running) {
        for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofMillis(100))) {
          JsonNode event = json.readTree(r.value());
          if (Topics.COURSE_REQUESTED.equals(r.topic())) {
            onCourseRequested(event);
          } else {
            onLessonRequested(event);
          }
        }
      }
    } catch (WakeupException e) {
      // closing
    } catch (RuntimeException e) {
      if (running) {
        throw e;
      }
    } finally {
      consumer.close();
    }
  }

  private void onCourseRequested(JsonNode event) {
    if (!event.isObject() || !event.path("payload").isObject()) {
      return; // test rows that are not real events
    }
    String topicNorm = event.at("/payload/topicNorm").asString("");
    Plan plan = plans.get(topicNorm);
    if (plan == null) {
      return;
    }
    plan.outlineCalls.incrementAndGet();
    String courseId = event.path("courseId").asString();
    topicOfCourse.put(courseId, topicNorm);

    ObjectNode out = envelope(Topics.COURSE_OUTLINED, event);
    ObjectNode payload = out.putObject("payload");
    if (plan.failNextOutline) {
      plan.failNextOutline = false;
      payload.put("status", "FAILED");
      payload.putObject("error").put("class", "PROVIDER_ERROR").put("message", "injected failure");
    } else {
      payload.put("status", "OK");
      payload.set("outline", outline(event.path("payload")));
    }
    payload.set("usage", usage("OUTLINE"));
    send(new ProducerRecord<>(Topics.COURSE_OUTLINED, courseId, checked(out)));
  }

  private void onLessonRequested(JsonNode event) {
    if (!event.isObject() || !event.path("payload").isObject()) {
      return;
    }
    String courseId = event.path("courseId").asString();
    String topicNorm = topicOfCourse.get(courseId);
    Plan plan = topicNorm == null ? null : plans.get(topicNorm);
    if (plan == null) {
      return;
    }
    plan.lessonCalls.incrementAndGet();
    JsonNode req = event.path("payload");
    String title = req.path("lessonTitle").asString();
    String position = title.replaceFirst("^Lesson (\\d+\\.\\d+):.*$", "$1");

    ObjectNode out = envelope(Topics.LESSON_COMPLETED, event);
    ObjectNode payload = out.putObject("payload");
    payload.put("lessonId", req.path("lessonId").asString());
    payload.put("revision", req.path("revision").asInt());
    payload.put("contentSchemaVersion", 1);
    if (plan.failAllLessons || plan.failingLessons.contains(position)) {
      payload.put("status", "FAILED");
      payload.set("usage", usage("LESSON"));
      payload
          .putObject("error")
          .put("class", "INVALID_SEMANTIC")
          .put("message", "injected failure for " + position);
    } else {
      payload.put("status", "SUCCEEDED");
      payload.set("content", lessonContent(title, req.path("courseTitle").asString()));
      payload.set("usage", usage("LESSON"));
    }
    ProducerRecord<String, String> record =
        new ProducerRecord<>(Topics.LESSON_COMPLETED, courseId, checked(out));
    int copies = plan.duplicate ? 2 : 1;
    for (int i = 0; i < copies; i++) {
      if (plan.hold) {
        synchronized (plan.held) {
          plan.held.addLast(record);
        }
      } else {
        send(record);
      }
    }
  }

  private ObjectNode envelope(String type, JsonNode task) {
    ObjectNode e = json.createObjectNode();
    e.put("eventId", UUID.randomUUID().toString());
    e.put("type", type);
    e.put("schemaVersion", 1);
    e.put("occurredAt", Instant.now().toString());
    e.put("jobId", task.path("jobId").asString());
    e.put("courseId", task.path("courseId").asString());
    e.put("attempt", task.path("attempt").asInt(1));
    return e;
  }

  private ObjectNode usage(String purpose) {
    ObjectNode usage = json.createObjectNode();
    usage
        .putArray("calls")
        .addObject()
        .put("purpose", purpose)
        .put("provider", "fake")
        .put("model", "fake-1")
        .put("promptTokens", 100)
        .put("completionTokens", 200)
        .put("latencyMs", 1)
        .put("outcome", "OK");
    return usage;
  }

  private ObjectNode outline(JsonNode request) {
    String topic = shorten(request.path("topic").asString());
    int modules = request.at("/constraints/modules/min").asInt(3);
    int lessons = request.at("/constraints/lessonsPerModule/min").asInt(3);
    ObjectNode outline = json.createObjectNode();
    outline.put("title", "Introduction to " + topic);
    outline.put("description", "A placeholder course about " + topic + " from the fake worker.");
    ArrayNode mods = outline.putArray("modules");
    for (int m = 1; m <= modules; m++) {
      ObjectNode module = mods.addObject();
      module.put("title", "Module " + m + ": " + topic);
      module.putArray("objectives").add("Understand part " + m + " of " + topic);
      module.put("videoQuery", topic + " part " + m);
      ArrayNode ls = module.putArray("lessons");
      for (int l = 1; l <= lessons; l++) {
        ls.addObject().put("title", "Lesson " + m + "." + l + ": " + topic);
      }
    }
    return outline;
  }

  private ObjectNode lessonContent(String title, String courseTitle) {
    ObjectNode content = json.createObjectNode();
    content.put("title", title);
    content.putArray("objectives").add("Explain the key idea of this lesson");
    ArrayNode blocks = content.putArray("blocks");
    blocks.addObject().put("type", "heading").put("level", 2).put("text", "Overview");
    blocks
        .addObject()
        .put("type", "paragraph")
        .put("text", "Part of " + courseTitle + ". Real content comes from the Go worker.");
    blocks
        .addObject()
        .put("type", "callout")
        .put("variant", "info")
        .put("text", "Generated by the API tests' fake worker.");
    ArrayNode mcqs = content.putArray("mcqs");
    for (int q = 1; q <= 3; q++) {
      ObjectNode mcq = mcqs.addObject();
      mcq.put("question", "Placeholder question " + q + "?");
      mcq.putArray("options").add("Option A").add("Option B").add("Option C").add("Option D");
      mcq.put("answerIndex", 0);
      mcq.put("explanation", "Option A is the placeholder answer.");
    }
    return content;
  }

  private String checked(ObjectNode event) {
    List<String> errors = schemas.validate(event.path("type").asString(), event);
    if (!errors.isEmpty()) {
      throw new IllegalStateException("fake worker built an invalid event: " + errors);
    }
    return json.writeValueAsString(event);
  }

  private void send(ProducerRecord<String, String> record) {
    try {
      producer.send(record).get(10, TimeUnit.SECONDS);
    } catch (Exception e) {
      throw new IllegalStateException("fake worker could not send to " + record.topic(), e);
    }
  }

  private static String shorten(String topic) {
    return topic.length() <= MAX_TOPIC_IN_TITLE
        ? topic
        : topic.substring(0, MAX_TOPIC_IN_TITLE - 3).strip() + "...";
  }

  @Override
  public void close() {
    running = false;
    consumer.wakeup();
    try {
      thread.join(5000);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    producer.close();
  }
}
