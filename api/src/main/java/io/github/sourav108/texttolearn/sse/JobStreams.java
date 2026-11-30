package io.github.sourav108.texttolearn.sse;

import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/**
 * Opens SSE streams, one virtual thread each, and closes them all when the API shuts down.
 *
 * <p>It stops in the default (latest-stopping-first) lifecycle phase, before the web server's
 * graceful shutdown, so open streams (up to 30 minutes long) never hold shutdown up. Each stream
 * gets a {@code server.shutdown} event first; clients reconnect, to another replica if needed, and
 * get a fresh snapshot.
 *
 * <p>Restartable: each {@link #start()} makes a new executor, since {@link #stop()} shuts the old
 * one down (Spring stops and restarts lifecycle beans, e.g. when the test framework pauses a cached
 * context). A stream opened while stopping is closed at once rather than failing the request.
 */
@Component
public class JobStreams implements SmartLifecycle {

  private final JobEventBus bus;
  private final JobSnapshots snapshots;
  private final SseProperties props;
  private final Set<JobStream> open = ConcurrentHashMap.newKeySet();
  private volatile ExecutorService threads;
  private volatile boolean running;

  public JobStreams(JobEventBus bus, JobSnapshots snapshots, SseProperties props) {
    this.bus = bus;
    this.snapshots = snapshots;
    this.props = props;
  }

  /** A stream of {@code jobId}; the caller has checked the user may see the job. */
  public SseEmitter open(UUID jobId) {
    SseEmitter emitter = new SseEmitter(props.timeout().toMillis());
    ExecutorService executor = threads;
    if (!running || executor == null) {
      emitter.complete();
      return emitter;
    }
    JobStream stream = new JobStream(jobId, emitter, snapshots, props);
    // Subscribe before the first snapshot is read, so no change falls in between.
    JobEventBus.Subscription subscription = bus.subscribe(jobId, stream);
    open.add(stream);
    try {
      executor.execute(() -> {
        try {
          stream.run();
        } finally {
          subscription.close();
          open.remove(stream);
        }
      });
    } catch (RejectedExecutionException e) {
      // Stopped between the check and here: the client reconnects, as after any shutdown.
      subscription.close();
      open.remove(stream);
      emitter.complete();
    }
    return emitter;
  }

  /** Streams currently open (for tests). */
  public int openCount() {
    return open.size();
  }

  @Override
  public synchronized void start() {
    if (threads == null || threads.isShutdown()) {
      threads = Executors.newVirtualThreadPerTaskExecutor();
    }
    running = true;
  }

  @Override
  public synchronized void stop() {
    running = false;
    // A distinct server.shutdown event, so clients reconnect instead of treating it as the end.
    open.forEach(JobStream::shutdown);
    if (threads != null) {
      threads.shutdown();
    }
  }

  @Override
  public boolean isRunning() {
    return running;
  }
}
