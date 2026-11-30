package io.github.sourav108.texttolearn.youtube;

import java.net.URI;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * YouTube Data API settings. {@code apiKey} is server-side only (env {@code YOUTUBE_API_KEY}); it
 * is never logged or sent to clients. Blank turns the lookup off: modules then show a search link.
 * {@code maxResults}: videos kept per module. {@code timeout}: one search, connect plus response.
 * {@code cacheTtl}: a cached result older than this is searched again (still one search per query).
 */
@ConfigurationProperties("ttl.youtube")
public record YouTubeProperties(
    String apiKey, URI baseUrl, int maxResults, Duration timeout, Duration cacheTtl) {

  public YouTubeProperties {
    if (baseUrl == null) {
      throw new IllegalArgumentException("ttl.youtube.base-url is required");
    }
    if (maxResults < 1 || maxResults > 50) {
      throw new IllegalArgumentException("ttl.youtube.max-results must be 1..50");
    }
    if (timeout == null || timeout.isNegative() || timeout.isZero()) {
      throw new IllegalArgumentException("ttl.youtube.timeout must be positive");
    }
    if (cacheTtl == null || cacheTtl.isNegative() || cacheTtl.isZero()) {
      throw new IllegalArgumentException("ttl.youtube.cache-ttl must be positive");
    }
  }

  public boolean enabled() {
    return apiKey != null && !apiKey.isBlank();
  }

  /** Never print the key, e.g. when the bound properties are logged. */
  @Override
  public String toString() {
    return "YouTubeProperties[enabled="
        + enabled()
        + ", baseUrl="
        + baseUrl
        + ", maxResults="
        + maxResults
        + ", timeout="
        + timeout
        + ", cacheTtl="
        + cacheTtl
        + "]";
  }
}
