package io.github.sourav108.texttolearn.support;

import java.io.IOException;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.test.context.DynamicPropertyRegistrar;

/** Points the API's YouTube client at a {@link FakeYouTube}, with a key, so lookups run. */
@TestConfiguration(proxyBeanMethods = false)
public class FakeYouTubeConfig {

  @Bean(destroyMethod = "close")
  FakeYouTube fakeYouTube() throws IOException {
    return new FakeYouTube();
  }

  @Bean
  DynamicPropertyRegistrar youTubeProperties(FakeYouTube youTube) {
    return registry -> {
      registry.add("ttl.youtube.base-url", youTube::baseUrl);
      registry.add("ttl.youtube.api-key", () -> FakeYouTube.KEY);
    };
  }
}
