package io.github.sourav108.texttolearn.support;

import io.github.sourav108.texttolearn.generation.CourseGenerator;
import io.github.sourav108.texttolearn.generation.GeneratedCourse;
import io.github.sourav108.texttolearn.generation.GenerationException;
import io.github.sourav108.texttolearn.generation.GenerationRequest;
import io.github.sourav108.texttolearn.generation.StubCourseGenerator;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/** Wraps the stub so tests can inject failures and latency and count calls per topic. */
public class ControllableGenerator implements CourseGenerator {

  private final StubCourseGenerator stub;
  private final Set<String> failOnce = ConcurrentHashMap.newKeySet();
  private final Map<String, AtomicInteger> calls = new ConcurrentHashMap<>();
  private volatile Duration delay = Duration.ZERO;

  public ControllableGenerator(StubCourseGenerator stub) {
    this.stub = stub;
  }

  /** The next generation for this normalised topic throws a GenerationException. */
  public void failNextFor(String topicNorm) {
    failOnce.add(topicNorm);
  }

  public void setDelay(Duration delay) {
    this.delay = delay;
  }

  public int callsFor(String topicNorm) {
    AtomicInteger n = calls.get(topicNorm);
    return n == null ? 0 : n.get();
  }

  @Override
  public GeneratedCourse generate(GenerationRequest request) {
    calls.computeIfAbsent(request.topicNorm(), k -> new AtomicInteger()).incrementAndGet();
    if (!delay.isZero()) {
      try {
        Thread.sleep(delay);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new GenerationException("interrupted", e);
      }
    }
    if (failOnce.remove(request.topicNorm())) {
      throw new GenerationException("injected failure");
    }
    return stub.generate(request);
  }
}
