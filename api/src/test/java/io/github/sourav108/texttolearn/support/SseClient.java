package io.github.sourav108.texttolearn.support;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Reads an SSE stream line by line on a background thread and hands out parsed events and comments,
 * so tests can assert on what arrives and in which order.
 */
public final class SseClient implements AutoCloseable {

  /** One event; {@code name} is "comment" for a {@code :} line. */
  public record Event(String id, String name, String data, Integer retry) {
    public JsonNode json(JsonMapper mapper) {
      return mapper.readTree(data);
    }
  }

  private static final Event END = new Event(null, "<end>", null, null);

  private final HttpResponse<Stream<String>> response;
  private final BlockingQueue<Event> events = new LinkedBlockingQueue<>();
  private final CompletableFuture<Void> reader;

  private SseClient(HttpResponse<Stream<String>> response) {
    this.response = response;
    this.reader = CompletableFuture.runAsync(this::read);
  }

  /** Connects; the response status and headers are available at once. */
  public static SseClient connect(int port, String path, String token) {
    HttpRequest.Builder req =
        HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
            .header("Accept", "text/event-stream")
            .GET();
    if (token != null) {
      req.header("Authorization", "Bearer " + token);
    }
    try {
      return new SseClient(
          HttpClient.newHttpClient().send(req.build(), HttpResponse.BodyHandlers.ofLines()));
    } catch (IOException e) {
      throw new IllegalStateException(e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }

  public int status() {
    return response.statusCode();
  }

  public String header(String name) {
    return response.headers().firstValue(name).orElse(null);
  }

  private void read() {
    String id = null;
    String name = null;
    Integer retry = null;
    StringBuilder data = null;
    try (Stream<String> lines = response.body()) {
      for (String line : (Iterable<String>) lines::iterator) {
        if (line.isEmpty()) {
          if (data != null || name != null) {
            events.add(new Event(id, name == null ? "message" : name, str(data), retry));
          }
          id = null;
          name = null;
          retry = null;
          data = null;
        } else if (line.startsWith(":")) {
          events.add(new Event(null, "comment", line.substring(1), null));
        } else {
          int colon = line.indexOf(':');
          String field = colon < 0 ? line : line.substring(0, colon);
          String value = colon < 0 ? "" : line.substring(colon + 1).replaceFirst("^ ", "");
          switch (field) {
            case "id" -> id = value;
            case "event" -> name = value;
            case "retry" -> retry = Integer.valueOf(value);
            case "data" -> {
              if (data == null) {
                data = new StringBuilder(value);
              } else {
                data.append('\n').append(value);
              }
            }
            default -> {}
          }
        }
      }
    } catch (RuntimeException e) {
      // connection closed by close()
    } finally {
      events.add(END);
    }
  }

  private static String str(StringBuilder b) {
    return b == null ? null : b.toString();
  }

  /** The next event that is not a comment. */
  public Event next() {
    while (true) {
      Event e = nextIncludingComments(Await.DEFAULT);
      if (!"comment".equals(e.name())) {
        return e;
      }
    }
  }

  /** The next event or comment; fails if none arrives in time or the stream ended. */
  public Event nextIncludingComments(Duration timeout) {
    try {
      Event e = events.poll(timeout.toMillis(), TimeUnit.MILLISECONDS);
      if (e == null) {
        throw new AssertionError("no SSE event within " + timeout);
      }
      if (e == END) {
        events.add(END);
        throw new AssertionError("SSE stream ended");
      }
      return e;
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
      throw new AssertionError(ex);
    }
  }

  /** Waits for the server to close the stream; returns the events (not comments) left unread. */
  public List<Event> awaitEnd() {
    List<Event> rest = new ArrayList<>();
    try {
      reader.get(Await.DEFAULT.toMillis(), TimeUnit.MILLISECONDS);
    } catch (Exception e) {
      throw new AssertionError("SSE stream did not end within " + Await.DEFAULT, e);
    }
    Event e;
    while ((e = events.poll()) != null) {
      if (e != END && !"comment".equals(e.name())) {
        rest.add(e);
      }
    }
    return rest;
  }

  @Override
  public void close() {
    response.body().close();
  }
}
