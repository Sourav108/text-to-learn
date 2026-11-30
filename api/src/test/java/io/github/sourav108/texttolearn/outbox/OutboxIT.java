package io.github.sourav108.texttolearn.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sourav108.texttolearn.event.EventSchemas;
import io.github.sourav108.texttolearn.event.Topics;
import io.github.sourav108.texttolearn.job.JobRepository;
import io.github.sourav108.texttolearn.sse.JobEventBus;
import io.github.sourav108.texttolearn.support.Api;
import io.github.sourav108.texttolearn.support.Await;
import io.github.sourav108.texttolearn.support.IntegrationTest;
import io.github.sourav108.texttolearn.support.KafkaTestClient;
import io.github.sourav108.texttolearn.support.RecordingPublisherConfig.RecordingPublisher;
import io.github.sourav108.texttolearn.support.TestJwts;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

@IntegrationTest
class OutboxIT {

  private static final Duration TIMEOUT = Duration.ofSeconds(20);

  @Value("${local.server.port}")
  private int port;

  @Autowired private JsonMapper json;
  @Autowired private JdbcClient jdbc;
  @Autowired private TransactionTemplate tx;
  @Autowired private OutboxRepository outbox;
  @Autowired private JobRepository jobs;
  @Autowired private JobEventBus bus;
  @Autowired private RecordingPublisher publisher;
  @Autowired private KafkaTestClient kafka;
  @Autowired private EventSchemas schemas;

  private Api api;

  @BeforeEach
  void setUp() {
    api = new Api(port, json);
  }

  @Test
  void aRolledBackTransactionLeavesNoOutboxRow() {
    String committed = "committed-" + UUID.randomUUID();
    String rolledBack = "rolled-back-" + UUID.randomUUID();

    tx.executeWithoutResult(s -> outbox.enqueue(Topics.LESSON_REQUESTED, committed, event()));
    tx.executeWithoutResult(s -> {
      outbox.enqueue(Topics.LESSON_REQUESTED, rolledBack, event());
      s.setRollbackOnly();
    });

    assertThat(rowsWithKey(committed)).isEqualTo(1);
    assertThat(rowsWithKey(rolledBack)).isZero();
  }

  @Test
  void postCoursesPublishesCourseRequestedAndMovesTheJobToOutlining() {
    String token = TestJwts.valid("auth0|outbox-" + UUID.randomUUID());
    JsonNode created =
        api.body(
            api.postCourse(token, UUID.randomUUID().toString(), "Outbox " + UUID.randomUUID()));
    String jobId = created.get("jobId").asString();
    String courseId = created.get("courseId").asString();

    ConsumerRecord<String, String> record =
        kafka.await(Topics.COURSE_REQUESTED, r -> courseId.equals(r.key()), 1, TIMEOUT).getFirst();
    JsonNode event = json.readTree(record.value());
    assertThat(schemas.validate(Topics.COURSE_REQUESTED, event)).isEmpty();
    assertThat(event.get("jobId").asString()).isEqualTo(jobId);
    assertThat(event.get("courseId").asString()).isEqualTo(courseId);
    assertThat(event.at("/payload/topic").asString()).startsWith("Outbox ");

    Await.until(
        "course.requested row marked published",
        () ->
            jdbc.sql(
                        "SELECT count(*) FROM outbox WHERE msg_key = :key AND published_at IS NOT NULL")
                    .param("key", courseId)
                    .query(Integer.class)
                    .single()
                == 1);
    Await.until("job OUTLINING", () -> "OUTLINING".equals(jobStatus(jobId)));
    JsonNode job = api.body(api.get("/jobs/" + jobId, token));
    assertThat(job.get("status").asString()).isEqualTo("OUTLINING");
    assertThat(job.get("startedAt").isNull()).isFalse();
  }

  @Test
  void concurrentRelaysNeverPublishTheSameRowTwice() throws Exception {
    int rows = 300;
    String prefix = "relay-race-" + UUID.randomUUID() + "-";
    tx.executeWithoutResult(s -> {
      for (int i = 0; i < rows; i++) {
        outbox.enqueue(Topics.LESSON_REQUESTED, prefix + i, event());
      }
    });
    List<Long> ids =
        jdbc.sql("SELECT id FROM outbox WHERE msg_key LIKE :p")
            .param("p", prefix + "%")
            .query(Long.class)
            .list();
    assertThat(ids).hasSize(rows);

    // Two more relays (as on two more API replicas) race the application's scheduled one.
    int relays = 2;
    CountDownLatch start = new CountDownLatch(1);
    try (ExecutorService pool = Executors.newFixedThreadPool(relays)) {
      List<Future<?>> runs = new ArrayList<>();
      for (int r = 0; r < relays; r++) {
        OutboxRelay relay = new OutboxRelay(outbox, publisher, jobs, bus, tx, 7);
        runs.add(
            pool.submit(() -> {
              start.await();
              while (unpublished(prefix) > 0) {
                relay.publishBatch();
              }
              return null;
            }));
      }
      start.countDown();
      for (Future<?> run : runs) {
        run.get();
      }
    }

    assertThat(unpublished(prefix)).isZero();
    for (long id : ids) {
      assertThat(publisher.sendsOf(id)).as("sends of outbox row %d", id).isEqualTo(1);
    }
  }

  private ObjectNode event() {
    return json.createObjectNode().put("note", "test row; not a real event");
  }

  private int rowsWithKey(String key) {
    return jdbc.sql("SELECT count(*) FROM outbox WHERE msg_key = :key")
        .param("key", key)
        .query(Integer.class)
        .single();
  }

  private int unpublished(String prefix) {
    return jdbc.sql("SELECT count(*) FROM outbox WHERE msg_key LIKE :p AND published_at IS NULL")
        .param("p", prefix + "%")
        .query(Integer.class)
        .single();
  }

  private String jobStatus(String jobId) {
    return jdbc.sql("SELECT status FROM jobs WHERE id = :id")
        .param("id", UUID.fromString(jobId))
        .query(String.class)
        .single();
  }
}
