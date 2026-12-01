package io.github.sourav108.texttolearn.sse;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sourav108.texttolearn.job.JobView;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/**
 * A stream closed because the API is shutting down must say so with its own event, so a client can
 * tell it from {@code job.finished} and reconnect.
 */
class JobStreamShutdownTest {

  /** Records the event names sent and whether the stream was completed. */
  static final class RecordingEmitter extends SseEmitter {
    final List<String> names = new CopyOnWriteArrayList<>();
    final List<String> raw = new CopyOnWriteArrayList<>();
    final CountDownLatch completed = new CountDownLatch(1);
    final CountDownLatch firstEvent = new CountDownLatch(1);

    @Override
    public void send(SseEventBuilder builder) {
      StringBuilder text = new StringBuilder();
      builder.build().forEach(d -> text.append(d.getData()));
      raw.add(text.toString());
      for (String line : text.toString().split("\n")) {
        if (line.startsWith("event:")) {
          names.add(line.substring("event:".length()));
        } else if (line.startsWith(":")) {
          names.add("comment");
        }
      }
      firstEvent.countDown();
    }

    @Override
    public void complete() {
      completed.countDown();
    }
  }

  private static final SseProperties PROPS =
      new SseProperties(
          Duration.ofSeconds(30),
          Duration.ofMinutes(30),
          Duration.ofSeconds(3),
          Duration.ofSeconds(60));

  /** A GENERATING job with no lessons yet. */
  private static JobSnapshots generating(UUID jobId) {
    JobView job =
        new JobView(
            jobId,
            "COURSE",
            "GENERATING",
            UUID.randomUUID(),
            9,
            0,
            0,
            null,
            OffsetDateTime.now(),
            OffsetDateTime.now(),
            null);
    return new JobSnapshots(null, null) {
      @Override
      public Optional<JobSnapshot> load(UUID id) {
        return Optional.of(new JobSnapshot(job, List.of()));
      }
    };
  }

  private static RecordingEmitter runUntilSnapshot(JobStream[] holder) throws InterruptedException {
    UUID jobId = UUID.randomUUID();
    RecordingEmitter emitter = new RecordingEmitter();
    JobStream stream = new JobStream(jobId, emitter, generating(jobId), PROPS);
    holder[0] = stream;
    Thread.ofVirtual().start(stream::run);
    assertThat(emitter.firstEvent.await(5, TimeUnit.SECONDS)).isTrue();
    return emitter;
  }

  @Test
  void shutdownSendsServerShutdownThenCloses() throws InterruptedException {
    JobStream[] stream = new JobStream[1];
    RecordingEmitter emitter = runUntilSnapshot(stream);

    stream[0].shutdown();

    assertThat(emitter.completed.await(5, TimeUnit.SECONDS)).isTrue();
    assertThat(emitter.names).containsExactly("snapshot", "server.shutdown");
    // Object data is serialised by the message converters later; here it is the record.
    assertThat(emitter.raw.getLast()).contains("reason=SHUTDOWN");
  }

  @Test
  void aClientSideCloseSendsNothing() throws InterruptedException {
    JobStream[] stream = new JobStream[1];
    RecordingEmitter emitter = runUntilSnapshot(stream);

    stream[0].close();

    assertThat(emitter.completed.await(5, TimeUnit.SECONDS)).isTrue();
    assertThat(emitter.names).containsExactly("snapshot");
  }

  /**
   * Spring may stop and start lifecycle beans again (the test framework pauses cached contexts this
   * way): streams must open after a restart.
   */
  @Test
  void streamsOpenAgainAfterAStopAndStart() throws InterruptedException {
    UUID jobId = UUID.randomUUID();
    JobStreams streams = new JobStreams(new JobEventBus(), generating(jobId), PROPS);
    streams.start();
    streams.stop();
    assertThat(streams.isRunning()).isFalse();

    streams.start();
    SseEmitter emitter = streams.open(jobId);
    assertThat(emitter).isNotNull();
    assertThat(streams.openCount()).isEqualTo(1);
    streams.stop();
  }
}
