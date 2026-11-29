package io.github.sourav108.texttolearn.support;

import io.github.sourav108.texttolearn.generation.StubCourseGenerator;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;

/** Makes {@link ControllableGenerator} the generator the service uses. */
@TestConfiguration(proxyBeanMethods = false)
public class GeneratorTestConfig {

  @Bean
  @Primary
  ControllableGenerator controllableGenerator(StubCourseGenerator stub) {
    return new ControllableGenerator(stub);
  }
}
