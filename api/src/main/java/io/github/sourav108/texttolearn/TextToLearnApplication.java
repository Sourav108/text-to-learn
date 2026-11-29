package io.github.sourav108.texttolearn;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

/** Entry point for the Text-to-Learn API service. */
@SpringBootApplication
@ConfigurationPropertiesScan
public class TextToLearnApplication {

  public static void main(String[] args) {
    SpringApplication.run(TextToLearnApplication.class, args);
  }
}
