package io.github.sourav108.texttolearn.sse;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sourav108.texttolearn.job.JobProperties;
import java.io.IOException;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.io.ClassPathResource;

/**
 * Shipped defaults for the SSE and stuck-job settings (integration tests shorten the keep-alive).
 */
class SseDefaultsTest {

  @Test
  void keepAliveIsFifteenSecondsAndStreamsLastThirtyMinutes() throws IOException {
    StandardEnvironment env = new StandardEnvironment();
    new YamlPropertySourceLoader()
        .load("application", new ClassPathResource("application.yml"))
        .forEach(env.getPropertySources()::addLast);

    SseProperties sse = Binder.get(env).bind("ttl.sse", SseProperties.class).get();

    assertThat(sse.keepAlive()).isEqualTo(Duration.ofSeconds(15));
    assertThat(sse.timeout()).isEqualTo(Duration.ofMinutes(30));
    assertThat(sse.reconnect()).isEqualTo(Duration.ofSeconds(3));
  }

  @Test
  void jobsAreFailedWhenReadAfterOneHour() throws IOException {
    StandardEnvironment env = new StandardEnvironment();
    new YamlPropertySourceLoader()
        .load("application", new ClassPathResource("application.yml"))
        .forEach(env.getPropertySources()::addLast);

    JobProperties jobs = Binder.get(env).bind("ttl.jobs", JobProperties.class).get();

    assertThat(jobs.maxAge()).isEqualTo(Duration.ofHours(1));
  }
}
