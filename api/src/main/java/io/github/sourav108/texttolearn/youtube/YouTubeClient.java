package io.github.sourav108.texttolearn.youtube;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * One {@code search.list} call (100 quota units). The key goes in the {@code x-goog-api-key}
 * header, not the URL, so it cannot leak through a logged URL or an exception message.
 */
@Component
public class YouTubeClient {

  /** Error reasons that mean the project's daily quota is gone (resets at midnight Pacific). */
  private static final Set<String> QUOTA_REASONS = Set.of("quotaExceeded", "dailyLimitExceeded");

  /** The daily quota is exhausted: no search will succeed until it resets. */
  public static class QuotaExceededException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    QuotaExceededException(String reason) {
      super("YouTube quota exhausted (" + reason + ")");
    }
  }

  /** Any other failed search: network, timeout, non-2xx, unreadable body. */
  public static class SearchFailedException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    SearchFailedException(String message, Throwable cause) {
      super(message, cause);
    }
  }

  private final YouTubeProperties props;
  private final JsonMapper json;
  private final HttpClient http;

  public YouTubeClient(YouTubeProperties props, JsonMapper json) {
    this.props = props;
    this.json = json;
    this.http = HttpClient.newBuilder().connectTimeout(props.timeout()).build();
  }

  public List<Video> search(String query) {
    String base = props.baseUrl().toString().replaceAll("/+$", "");
    URI uri =
        URI.create(
            base
                + "/search?part=snippet&type=video&safeSearch=strict&maxResults="
                + props.maxResults()
                + "&q="
                + URLEncoder.encode(query, StandardCharsets.UTF_8));
    HttpRequest request =
        HttpRequest.newBuilder(uri)
            .timeout(props.timeout())
            .header("x-goog-api-key", props.apiKey())
            .header("Accept", "application/json")
            .GET()
            .build();
    HttpResponse<String> response;
    try {
      response = http.send(request, HttpResponse.BodyHandlers.ofString());
    } catch (IOException e) {
      throw new SearchFailedException("YouTube search failed: " + e.getClass().getSimpleName(), e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new SearchFailedException("YouTube search interrupted", e);
    }
    JsonNode body = parse(response.body());
    if (response.statusCode() / 100 != 2) {
      for (JsonNode error : body.path("error").path("errors")) {
        String reason = error.path("reason").asString("");
        if (QUOTA_REASONS.contains(reason)) {
          throw new QuotaExceededException(reason);
        }
      }
      throw new SearchFailedException(
          "YouTube search returned HTTP " + response.statusCode(), null);
    }
    List<Video> videos = new ArrayList<>();
    for (JsonNode item : body.path("items")) {
      String id = item.path("id").path("videoId").asString("");
      if (id.isEmpty()) {
        continue; // type=video should make every item a video; skip anything else
      }
      JsonNode snippet = item.path("snippet");
      videos.add(
          new Video(
              id,
              unescape(snippet.path("title").asString("")),
              unescape(snippet.path("channelTitle").asString("")),
              snippet.path("thumbnails").path("medium").path("url").asString(null)));
    }
    return videos;
  }

  /** search.list returns titles HTML-escaped ({@code &#39;}, {@code &amp;}, ...). */
  static String unescape(String s) {
    return s.replace("&quot;", "\"")
        .replace("&#39;", "'")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&amp;", "&");
  }

  private JsonNode parse(String body) {
    try {
      return json.readTree(body == null || body.isBlank() ? "{}" : body);
    } catch (RuntimeException e) {
      throw new SearchFailedException("YouTube search returned an unreadable body", e);
    }
  }
}
