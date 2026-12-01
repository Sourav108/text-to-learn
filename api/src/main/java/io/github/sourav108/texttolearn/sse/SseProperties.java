package io.github.sourav108.texttolearn.sse;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * SSE stream settings. {@code keepAlive}: idle time after which a {@code : ping} comment is sent
 * (15s keeps streams open through Cloudflare's idle timeout). {@code timeout}: longest a stream
 * stays open; the client reconnects and gets a fresh snapshot. {@code reconnect}: the {@code
 * retry:} delay suggested to clients. {@code resync}: how often an idle stream re-reads its job and
 * sends a fresh snapshot if anything changed, which bounds how late a client learns of an event
 * lost between replicas (Redis down while another replica published it).
 */
@ConfigurationProperties("ttl.sse")
public record SseProperties(
    Duration keepAlive, Duration timeout, Duration reconnect, Duration resync) {

  public SseProperties {
    positive(keepAlive, "keep-alive");
    positive(timeout, "timeout");
    positive(reconnect, "reconnect");
    positive(resync, "resync");
  }

  private static void positive(Duration d, String name) {
    if (d == null || d.isNegative() || d.isZero()) {
      throw new IllegalArgumentException("ttl.sse." + name + " must be positive");
    }
  }
}
