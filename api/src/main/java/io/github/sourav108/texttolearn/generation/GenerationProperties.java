package io.github.sourav108.texttolearn.generation;

import org.springframework.boot.context.properties.ConfigurationProperties;

/** Course shape and prompt version. Changing the prompt bumps {@code promptVersion}. */
@ConfigurationProperties("ttl.generation")
public record GenerationProperties(int promptVersion, Range modules, Range lessonsPerModule) {

  public GenerationProperties {
    if (promptVersion < 1) {
      throw new IllegalArgumentException("ttl.generation.prompt-version must be >= 1");
    }
  }

  /** Inclusive bounds. */
  public record Range(int min, int max) {
    public Range {
      if (min < 1 || max < min) {
        throw new IllegalArgumentException("invalid range " + min + ".." + max);
      }
    }

    public boolean contains(int n) {
      return n >= min && n <= max;
    }
  }
}
