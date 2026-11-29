package io.github.sourav108.texttolearn.generation;

import java.net.URI;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Where the Go worker listens and how long to wait for it. {@code readTimeout} must exceed the
 * worker's {@code GENERATE_TIMEOUT}, so the worker reports its own timeout (with usage) before the
 * API gives up on the connection.
 */
@ConfigurationProperties("ttl.worker")
public record WorkerProperties(URI baseUrl, Duration connectTimeout, Duration readTimeout) {

  public WorkerProperties {
    if (baseUrl == null) {
      throw new IllegalArgumentException("ttl.worker.base-url is required");
    }
    if (connectTimeout == null || connectTimeout.isNegative() || connectTimeout.isZero()) {
      throw new IllegalArgumentException("ttl.worker.connect-timeout must be positive");
    }
    if (readTimeout == null || readTimeout.isNegative() || readTimeout.isZero()) {
      throw new IllegalArgumentException("ttl.worker.read-timeout must be positive");
    }
  }
}
