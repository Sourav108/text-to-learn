package io.github.sourav108.texttolearn.sse;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sourav108.texttolearn.job.JobView;
import io.github.sourav108.texttolearn.sse.JobStreamShutdownTest.RecordingEmitter;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/**
 * A stream re-reads its job when told to (the Redis subscription came back) and on its own while
 * idle, and sends a snapshot only when something changed: an event lost between replicas delays a
 * client but never leaves it stuck.
 */
class JobStreamResyncTest {

  private static final UUID LESSON = UUID.randomUUID();

  private static JobSnapshot snapshot(UUID jobId, String jobStatus, String lessonStatus) {
    JobView job =
        new JobView(
            jobId,
            "COURSE",
            jobStatus,
            UUID.randomUUID(),
            1,
            "SUCCEEDED".equals(lessonStatus) ? 1 : 0,
            0,
            null,
            OffsetDateTime.now(),
            OffsetDateTime.now(),
            null);
    return new JobSnapshot(
        job,
        List.of(new JobSnapshot.LessonState(LESSON, UUID.randomUUID(), 1, 1, "L1", lessonStatus)));
  }

  private static JobSnapshots from(AtomicReference<JobSnapshot> current) {
    return new JobSnapshots(null, null) {
      @Override
      public Optional<JobSnapshot> load(UUID id) {
        return Optional.of(current.get());
      }
    };
  }

  private static SseProperties props(Duration keepAlive, Duration resync) {
    return new SseProperties(keepAlive, Duration.ofMinutes(30), Duration.ofSeconds(3), resync);
  }

  private static void awaitNames(RecordingEmitter emitter, int count) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (emitter.names.size() < count && System.nanoTime() < deadline) {
      Thread.sleep(10);
    }
  }

  @Test
  void resyncSendsASnapshotOnlyWhenTheJobMoved() throws InterruptedException {
    UUID jobId = UUID.randomUUID();
    AtomicReference<JobSnapshot> current =
        new AtomicReference<>(snapshot(jobId, "GENERATING", "QUEUED"));
    RecordingEmitter emitter = new RecordingEmitter();
    JobStream stream =
        new JobStream(
            jobId, emitter, from(current), props(Duration.ofMinutes(1), Duration.ofMinutes(1)));
    Thread.ofVirtual().start(stream::run);
    assertThat(emitter.firstEvent.await(5, TimeUnit.SECONDS)).isTrue();

    stream.onEvent(new JobEvent.Resync(jobId)); // nothing changed: nothing sent
    current.set(snapshot(jobId, "GENERATING", "SUCCEEDED")); // a lesson event was lost
    stream.onEvent(new JobEvent.Resync(jobId));
    awaitNames(emitter, 2);
    stream.close();

    assertThat(emitter.completed.await(5, TimeUnit.SECONDS)).isTrue();
    assertThat(emitter.names).containsExactly("snapshot", "snapshot");
  }

  @Test
  void anIdleStreamFindsAMissedFinishOnItsOwn() throws InterruptedException {
    UUID jobId = UUID.randomUUID();
    AtomicReference<JobSnapshot> current =
        new AtomicReference<>(snapshot(jobId, "GENERATING", "QUEUED"));
    RecordingEmitter emitter = new RecordingEmitter();
    JobStream stream =
        new JobStream(
            jobId, emitter, from(current), props(Duration.ofMillis(50), Duration.ofMillis(100)));
    Thread.ofVirtual().start(stream::run);
    assertThat(emitter.firstEvent.await(5, TimeUnit.SECONDS)).isTrue();

    // The job finished on another replica and its events never arrived.
    current.set(snapshot(jobId, "COMPLETED", "SUCCEEDED"));

    assertThat(emitter.completed.await(5, TimeUnit.SECONDS)).isTrue();
    assertThat(emitter.names.getFirst()).isEqualTo("snapshot");
    assertThat(emitter.names.stream().filter(n -> !n.equals("comment")).toList())
        .containsExactly("snapshot", "snapshot", "job.finished");
  }

  @Test
  void deltasFromTwoReplicasArrivingOutOfOrderNeverLowerTheCounters() throws InterruptedException {
    UUID jobId = UUID.randomUUID();
    UUID x = UUID.randomUUID();
    UUID y = UUID.randomUUID();
    JobView job =
        new JobView(
            jobId,
            "COURSE",
            "GENERATING",
            UUID.randomUUID(),
            9,
            4,
            0,
            null,
            OffsetDateTime.now(),
            OffsetDateTime.now(),
            null);
    JobSnapshot initial =
        new JobSnapshot(
            job,
            List.of(
                new JobSnapshot.LessonState(x, UUID.randomUUID(), 1, 1, "X", "QUEUED"),
                new JobSnapshot.LessonState(y, UUID.randomUUID(), 1, 2, "Y", "QUEUED")));
    RecordingEmitter emitter = new RecordingEmitter();
    JobStream stream =
        new JobStream(
            jobId,
            emitter,
            from(new AtomicReference<>(initial)),
            props(Duration.ofMinutes(1), Duration.ofMinutes(1)));
    Thread.ofVirtual().start(stream::run);
    assertThat(emitter.firstEvent.await(5, TimeUnit.SECONDS)).isTrue();

    // Y (done=6) committed on this replica arrives first; X (done=5) from the other one after.
    stream.onEvent(new JobEvent.LessonFinished(jobId, y, "SUCCEEDED", 9, 6, 0));
    stream.onEvent(new JobEvent.LessonFinished(jobId, x, "SUCCEEDED", 9, 5, 0));
    awaitNames(emitter, 3);
    stream.close();
    assertThat(emitter.completed.await(5, TimeUnit.SECONDS)).isTrue();

    assertThat(emitter.names).containsExactly("snapshot", "lesson.completed", "lesson.completed");
    assertThat(emitter.raw.get(1)).contains("lessonId=" + y).contains("doneLessons=6");
    assertThat(emitter.raw.get(2)).contains("lessonId=" + x).contains("doneLessons=6");
  }
}
