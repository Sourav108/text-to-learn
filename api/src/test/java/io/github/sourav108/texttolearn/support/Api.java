package io.github.sourav108.texttolearn.support;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Minimal HTTP client for the API under test. */
public final class Api {

  private final HttpClient http = HttpClient.newHttpClient();
  private final String base;
  private final JsonMapper json;

  public Api(int port, JsonMapper json) {
    this.base = "http://localhost:" + port;
    this.json = json;
  }

  public HttpResponse<String> get(String path, String token) {
    HttpRequest.Builder req = HttpRequest.newBuilder(URI.create(base + path)).GET();
    if (token != null) {
      req.header("Authorization", "Bearer " + token);
    }
    return send(req.build());
  }

  /** GET with the body as bytes (e.g. a PDF). */
  public HttpResponse<byte[]> getBytes(String path, String token) {
    HttpRequest req =
        HttpRequest.newBuilder(URI.create(base + path))
            .header("Authorization", "Bearer " + token)
            .GET()
            .build();
    try {
      return http.send(req, HttpResponse.BodyHandlers.ofByteArray());
    } catch (IOException e) {
      throw new IllegalStateException(e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }

  public HttpResponse<String> postCourse(String token, String idempotencyKey, String topic) {
    String body = json.writeValueAsString(json.createObjectNode().put("topic", topic));
    return postRaw("/courses", token, idempotencyKey, body);
  }

  public HttpResponse<String> postRaw(
      String path, String token, String idempotencyKey, String body) {
    HttpRequest.Builder req =
        HttpRequest.newBuilder(URI.create(base + path))
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(body));
    if (token != null) {
      req.header("Authorization", "Bearer " + token);
    }
    if (idempotencyKey != null) {
      req.header("Idempotency-Key", idempotencyKey);
    }
    return send(req.build());
  }

  public JsonNode body(HttpResponse<String> response) {
    return json.readTree(response.body());
  }

  private HttpResponse<String> send(HttpRequest request) {
    try {
      return http.send(request, HttpResponse.BodyHandlers.ofString());
    } catch (IOException e) {
      throw new IllegalStateException(e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }
}
