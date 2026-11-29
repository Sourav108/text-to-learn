package io.github.sourav108.texttolearn.pipeline;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * How {@code POST /courses} generates a course.
 *
 * <ul>
 *   <li>{@code sync}: the request calls the generator (worker HTTP or stub) and waits (Milestone
 *       1).
 *   <li>{@code async}: the request writes a {@code course.requested} outbox row; the relay, Kafka
 *       and the workers do the rest (Milestone 2). Kafka beans (relay, listeners, DLQ handler)
 *       exist only in this mode.
 * </ul>
 *
 * <p>Milestone 2 part A ships the async path up to lesson fan-out with {@code sync} as the default,
 * so {@code main} keeps generating whole courses; part B adds the lesson path, makes {@code async}
 * the default and removes {@code sync}.
 */
@ConfigurationProperties("ttl.pipeline")
public record PipelineProperties(Mode mode) {

  /** Property name for {@code @ConditionalOnProperty}. */
  public static final String MODE = "ttl.pipeline.mode";

  public PipelineProperties {
    if (mode == null) {
      mode = Mode.SYNC;
    }
  }

  public boolean async() {
    return mode == Mode.ASYNC;
  }

  /** Generation modes. */
  public enum Mode {
    SYNC,
    ASYNC
  }
}
