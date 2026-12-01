package io.github.sourav108.texttolearn.sse;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.MediaType;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/**
 * One client's stream of one job, driven by its own (virtual) thread.
 *
 * <p>The stream subscribes to the bus <em>before</em> reading its first snapshot, so no change can
 * fall between the snapshot and the deltas. Events that arrive for changes the snapshot already
 * shows are dropped: the stream remembers the status and lesson statuses it has sent and forwards
 * only what moves them forward. Anything it cannot place (a lesson it has not seen) makes it send a
 * fresh snapshot instead. A client therefore never needs replay, and never sees state go back.
 *
 * <p>Events sent:
 *
 * <ul>
 *   <li>{@code snapshot}: {@link JobSnapshot}, first, and whenever the stream re-syncs;
 *   <li>{@code lesson.completed} / {@code lesson.failed}: {@code {lessonId, status, totalLessons,
 *       doneLessons, failedLessons}};
 *   <li>{@code job.status}: a {@link JobSnapshot} after the job's status changed (the outline step
 *       adds the lessons);
 *   <li>{@code job.finished}: {@code {status}} once the job is terminal, then the stream closes;
 *   <li>{@code server.shutdown}: {@code {reason: "SHUTDOWN"}} when this API instance is going away,
 *       then the stream closes. The job is <em>not</em> finished: the client reconnects (after
 *       {@code retry}) and gets a fresh snapshot.
 * </ul>
 *
 * Only {@code job.finished} means the job is over; a stream that closes without it (shutdown,
 * timeout, network) should be reconnected.
 *
 * <p>Idle streams get a {@code : ping} comment every {@code keepAlive}. A stream that has not read
 * its job for {@code resync} re-reads it on the next ping and sends a fresh snapshot if anything
 * changed: with several API replicas, events reach this one over Redis, and one lost while Redis
 * was down must not leave the client stuck.
 */
final class JobStream implements JobEventBus.Subscriber {

  private static final Logger log = LoggerFactory.getLogger(JobStream.class);
  private static final Object CLOSE = new Object();
  private static final Object SHUTDOWN = new Object();

  /** Data of a lesson delta. */
  record LessonDelta(
      UUID lessonId, String status, int totalLessons, int doneLessons, int failedLessons) {}

  /** Data of {@code job.finished}. */
  record Finished(String status) {}

  /** Data of {@code server.shutdown}. */
  record Closing(String reason) {}

  private final UUID jobId;
  private final SseEmitter emitter;
  private final JobSnapshots snapshots;
  private final SseProperties props;
  private final BlockingQueue<Object> queue = new LinkedBlockingQueue<>();

  // Only touched by the stream's own thread.
  private long nextId = 1;
  private boolean first = true;
  private long lastLoadNanos;
  private String sentStatus;
  // Counters only go up: with several replicas, two lessons committed on different replicas can
  // arrive in either order (one locally, one over Redis), so a delta never lowers what was sent.
  private int sentDone;
  private int sentFailed;
  private final Map<UUID, String> sentLessons = new HashMap<>();

  JobStream(UUID jobId, SseEmitter emitter, JobSnapshots snapshots, SseProperties props) {
    this.jobId = jobId;
    this.emitter = emitter;
    this.snapshots = snapshots;
    this.props = props;
    emitter.onCompletion(this::close);
    emitter.onTimeout(this::close);
    emitter.onError(e -> close());
  }

  @Override
  public void onEvent(JobEvent event) {
    queue.offer(event);
  }

  /** Ends the stream without a message (client gone, timeout). */
  void close() {
    queue.offer(CLOSE);
  }

  /** Tells the client this instance is going away, then ends the stream. */
  void shutdown() {
    queue.offer(SHUTDOWN);
  }

  /** Streams until the job finishes or the stream is closed. */
  void run() {
    try {
      if (!sendSnapshot("snapshot")) {
        return;
      }
      long keepAliveMs = props.keepAlive().toMillis();
      while (true) {
        Object item = queue.poll(keepAliveMs, TimeUnit.MILLISECONDS);
        if (item == null) {
          emitter.send(SseEmitter.event().comment(" ping"));
          if (System.nanoTime() - lastLoadNanos >= props.resync().toNanos() && !resyncIfChanged()) {
            return;
          }
        } else if (item == CLOSE) {
          emitter.complete();
          return;
        } else if (item == SHUTDOWN) {
          emitter.send(
              SseEmitter.event()
                  .id(String.valueOf(nextId++))
                  .name("server.shutdown")
                  .data(new Closing("SHUTDOWN"), MediaType.APPLICATION_JSON));
          emitter.complete();
          return;
        } else if (!handle((JobEvent) item)) {
          return;
        }
      }
    } catch (IOException | IllegalStateException e) {
      // The client went away, or the emitter already completed: the container cleans up.
      log.debug("job stream ended job={}: {}", jobId, e.toString());
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      emitter.complete();
    } catch (RuntimeException e) {
      log.warn("job stream failed job={}", jobId, e);
      emitter.completeWithError(e);
    }
  }

  /**
   * @return false once the stream has finished
   */
  private boolean handle(JobEvent event) throws IOException {
    return switch (event) {
      case JobEvent.StatusChanged s -> sendSnapshotIfStatusMoved();
      case JobEvent.LessonFinished l -> sendLesson(l);
      case JobEvent.Resync r -> resyncIfChanged();
    };
  }

  /** Sends a fresh snapshot only if the job or a lesson moved since the last one sent. */
  private boolean resyncIfChanged() throws IOException {
    Optional<JobSnapshot> loaded = load();
    if (loaded.isPresent() && !changed(loaded.get())) {
      return true;
    }
    return send("snapshot", loaded);
  }

  private boolean changed(JobSnapshot snapshot) {
    if (!snapshot.job().status().equals(sentStatus)
        || snapshot.lessons().size() != sentLessons.size()) {
      return true;
    }
    return snapshot.lessons().stream().anyMatch(l -> !l.status().equals(sentLessons.get(l.id())));
  }

  private Optional<JobSnapshot> load() {
    lastLoadNanos = System.nanoTime();
    return snapshots.load(jobId);
  }

  private boolean sendSnapshotIfStatusMoved() throws IOException {
    Optional<JobSnapshot> snapshot = load();
    if (snapshot.isPresent() && snapshot.get().job().status().equals(sentStatus)) {
      return true; // already sent (the event raced a snapshot)
    }
    return send("job.status", snapshot);
  }

  private boolean sendLesson(JobEvent.LessonFinished l) throws IOException {
    String known = sentLessons.get(l.lessonId());
    if (known == null) {
      return sendSnapshot("snapshot"); // a lesson this client has not seen: re-sync
    }
    if (known.equals("SUCCEEDED") || known.equals("FAILED")) {
      return true; // the snapshot already showed it
    }
    sentLessons.put(l.lessonId(), l.status());
    sentDone = Math.max(sentDone, l.doneLessons());
    sentFailed = Math.max(sentFailed, l.failedLessons());
    String name = "SUCCEEDED".equals(l.status()) ? "lesson.completed" : "lesson.failed";
    emitter.send(
        SseEmitter.event()
            .id(String.valueOf(nextId++))
            .name(name)
            .data(
                new LessonDelta(l.lessonId(), l.status(), l.totalLessons(), sentDone, sentFailed),
                MediaType.APPLICATION_JSON));
    return true;
  }

  private boolean sendSnapshot(String name) throws IOException {
    return send(name, load());
  }

  /** Sends a snapshot event; finishes the stream if the job is terminal (or gone). */
  private boolean send(String name, Optional<JobSnapshot> loaded) throws IOException {
    if (loaded.isEmpty()) {
      emitter.complete();
      return false;
    }
    JobSnapshot snapshot = loaded.get();
    sentStatus = snapshot.job().status();
    sentDone = snapshot.job().doneLessons();
    sentFailed = snapshot.job().failedLessons();
    sentLessons.clear();
    snapshot.lessons().forEach(l -> sentLessons.put(l.id(), l.status()));
    SseEmitter.SseEventBuilder event =
        SseEmitter.event()
            .id(String.valueOf(nextId++))
            .name(name)
            .data(snapshot, MediaType.APPLICATION_JSON);
    if (first) {
      event.reconnectTime(props.reconnect().toMillis());
      first = false;
    }
    emitter.send(event);
    if (snapshot.terminal()) {
      emitter.send(
          SseEmitter.event()
              .id(String.valueOf(nextId++))
              .name("job.finished")
              .data(new Finished(sentStatus), MediaType.APPLICATION_JSON));
      emitter.complete();
      return false;
    }
    return true;
  }
}
