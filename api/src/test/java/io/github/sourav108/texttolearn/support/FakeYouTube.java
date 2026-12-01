package io.github.sourav108.texttolearn.support;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * A stand-in for the YouTube Data API's {@code search.list}, so no test calls YouTube. The query
 * decides the answer:
 *
 * <ul>
 *   <li>contains {@code quota-exhausted}: 403 with reason {@code quotaExceeded}, until {@link
 *       #resetQuota} (then a normal answer);
 *   <li>contains {@code server-error}: 500;
 *   <li>otherwise two videos whose titles carry HTML entities, as the real API returns them.
 * </ul>
 *
 * A request without the expected key in {@code x-goog-api-key} gets 400 {@code keyInvalid}.
 */
public final class FakeYouTube implements AutoCloseable {

  public static final String KEY = "test-youtube-key-never-served";

  private final HttpServer server;
  private volatile boolean quotaReset;
  private final List<String> queries = new CopyOnWriteArrayList<>();
  private final List<String> rawQueryStrings = new CopyOnWriteArrayList<>();

  public FakeYouTube() throws IOException {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext("/youtube/v3/search", this::search);
    server.start();
  }

  public String baseUrl() {
    return "http://127.0.0.1:" + server.getAddress().getPort() + "/youtube/v3";
  }

  /** Every {@code q} searched, in order. */
  public List<String> queries() {
    return List.copyOf(queries);
  }

  /** Every request's raw query string (to check the key is never in the URL). */
  public List<String> rawQueryStrings() {
    return List.copyOf(rawQueryStrings);
  }

  /** YouTube's daily reset: {@code quota-exhausted} queries succeed until {@link #exhaustQuota}. */
  public void resetQuota() {
    quotaReset = true;
  }

  public void exhaustQuota() {
    quotaReset = false;
  }

  public long count(String q) {
    return queries.stream().filter(q::equals).count();
  }

  private void search(HttpExchange ex) throws IOException {
    String raw = ex.getRequestURI().getRawQuery();
    rawQueryStrings.add(raw);
    String q = "";
    for (String pair : raw.split("&")) {
      if (pair.startsWith("q=")) {
        q = URLDecoder.decode(pair.substring(2), StandardCharsets.UTF_8);
      }
    }
    queries.add(q);
    if (!KEY.equals(ex.getRequestHeaders().getFirst("x-goog-api-key"))) {
      respond(ex, 400, error(400, "keyInvalid"));
    } else if (q.contains("quota-exhausted") && !quotaReset) {
      respond(ex, 403, error(403, "quotaExceeded"));
    } else if (q.contains("server-error")) {
      respond(ex, 500, error(500, "backendError"));
    } else {
      String safe = q.replace("\\", "").replace("\"", "");
      respond(
          ex,
          200,
          """
          {"kind":"youtube#searchListResponse","items":[
            {"id":{"kind":"youtube#video","videoId":"vid1"},
             "snippet":{"title":"%s: Tom &amp; Jerry&#39;s guide","channelTitle":"Chan &quot;One&quot;",
                        "thumbnails":{"medium":{"url":"https://i.ytimg.com/vi/vid1/mqdefault.jpg"}}}},
            {"id":{"kind":"youtube#video","videoId":"vid2"},
             "snippet":{"title":"%s part 2","channelTitle":"Chan Two","thumbnails":{}}}
          ]}
          """
              .formatted(safe, safe));
    }
  }

  private static String error(int code, String reason) {
    return """
    {"error":{"code":%d,"message":"stub","errors":[{"domain":"youtube","reason":"%s"}]}}
    """
        .formatted(code, reason);
  }

  private static void respond(HttpExchange ex, int status, String body) throws IOException {
    byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
    ex.getResponseHeaders().set("Content-Type", "application/json");
    ex.sendResponseHeaders(status, bytes.length);
    try (var out = ex.getResponseBody()) {
      out.write(bytes);
    }
  }

  @Override
  public void close() {
    server.stop(0);
  }
}
