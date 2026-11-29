package io.github.sourav108.texttolearn.generation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.networknt.schema.Schema;
import com.networknt.schema.SchemaLocation;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SpecificationVersion;
import com.sun.net.httpserver.HttpServer;
import io.github.sourav108.texttolearn.generation.GenerationProperties.Range;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/** The worker client against an in-process HTTP server serving the contract fixtures. */
class WorkerCourseGeneratorTest {

  private static final String ID_PREFIX =
      "https://github.com/Sourav108/text-to-learn/blob/main/contracts/";
  private static final Path CONTRACTS = Path.of(System.getProperty("contracts.dir"));
  private static final GenerationRequest REQUEST =
      new GenerationRequest(
          "Intro to Kafka!", "intro to kafka", 1, new Range(3, 6), new Range(3, 5));

  private final JsonMapper json = JsonMapper.builder().build();
  private final AtomicReference<String> receivedBody = new AtomicReference<>();
  private final AtomicReference<String> receivedPath = new AtomicReference<>();
  private HttpServer server;
  private volatile int status = 200;
  private volatile String responseBody = "{}";
  private volatile Duration delay = Duration.ZERO;

  @BeforeEach
  void start() throws IOException {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/",
        exchange -> {
          receivedPath.set(exchange.getRequestMethod() + " " + exchange.getRequestURI().getPath());
          receivedBody.set(
              new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
          try {
            Thread.sleep(delay);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          byte[] bytes = responseBody.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          try {
            exchange.sendResponseHeaders(status, bytes.length);
            try (OutputStream out = exchange.getResponseBody()) {
              out.write(bytes);
            }
          } catch (IOException e) {
            // The client gave up (timeout test).
          }
        });
    server.start();
  }

  @AfterEach
  void stop() {
    server.stop(0);
  }

  private WorkerCourseGenerator client(Duration readTimeout) {
    URI base = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
    return new WorkerCourseGenerator(
        new WorkerProperties(base, Duration.ofSeconds(1), readTimeout), json);
  }

  private WorkerCourseGenerator client() {
    return client(Duration.ofSeconds(5));
  }

  private static String fixture(String name) throws IOException {
    return Files.readString(CONTRACTS.resolve("examples/http").resolve(name));
  }

  /** Loads a contract by $id, serving every contracts/ $id from disk (never the network). */
  private static Schema contract(String path) {
    SchemaRegistry registry =
        SchemaRegistry.withDefaultDialect(
            SpecificationVersion.DRAFT_2020_12,
            b ->
                b.schemas(id -> {
                  if (!id.startsWith(ID_PREFIX)) {
                    return null;
                  }
                  try {
                    return Files.readString(CONTRACTS.resolve(id.substring(ID_PREFIX.length())));
                  } catch (IOException e) {
                    throw new UncheckedIOException(e);
                  }
                }));
    return registry.getSchema(SchemaLocation.of(ID_PREFIX + path));
  }

  @Test
  void sendsAContractValidRequestAndMapsTheResponse() throws IOException {
    responseBody = fixture("generate-response.valid.json");

    GeneratedCourse course = client().generate(REQUEST);

    assertThat(receivedPath.get()).isEqualTo("POST /v1/generate");
    JsonNode sent = json.readTree(receivedBody.get());
    assertThat(contract("http/generate-request.schema.json").validate(sent)).isEmpty();
    assertThat(sent.get("topicNorm").asString()).isEqualTo("intro to kafka");
    assertThat(sent.at("/constraints/lessonsPerModule/max").asInt()).isEqualTo(5);

    JsonNode expected = json.readTree(responseBody);
    JsonNode outline = expected.get("outline");
    assertThat(course.title()).isEqualTo(outline.get("title").asString());
    assertThat(course.description()).isEqualTo(outline.get("description").asString());
    assertThat(course.modules()).hasSize(outline.get("modules").size());
    for (int m = 0; m < course.modules().size(); m++) {
      GeneratedCourse.Module module = course.modules().get(m);
      JsonNode om = outline.get("modules").get(m);
      assertThat(module.title()).isEqualTo(om.get("title").asString());
      assertThat(module.videoQuery()).isEqualTo(om.get("videoQuery").asString());
      assertThat(module.objectives()).hasSize(om.get("objectives").size());
      assertThat(module.lessons()).hasSize(om.get("lessons").size());
      for (int l = 0; l < module.lessons().size(); l++) {
        assertThat(module.lessons().get(l).title())
            .isEqualTo(om.get("lessons").get(l).get("title").asString());
        assertThat(module.lessons().get(l).content())
            .isEqualTo(expected.at("/lessons/" + m + "/" + l));
      }
    }
  }

  /** Guards against a vacuous pass: the request schema must reject the invalid fixture. */
  @Test
  void requestContractRejectsTheInvalidFixture() throws IOException {
    Schema schema = contract("http/generate-request.schema.json");
    assertThat(schema.validate(json.readTree(fixture("generate-request.valid.json")))).isEmpty();
    assertThat(schema.validate(json.readTree(fixture("generate-request.invalid.json"))))
        .isNotEmpty();
  }

  @Test
  void workerErrorBecomesAGenerationExceptionWithItsClass() throws IOException {
    status = 502;
    responseBody = fixture("generate-error.valid.json");

    assertThatThrownBy(() -> client().generate(REQUEST))
        .isInstanceOf(GenerationException.class)
        .hasMessage("INVALID_SYNTAX: lesson 1.2: response is not valid JSON");
  }

  @Test
  void longWorkerMessagesAreTruncated() throws IOException {
    status = 502;
    ObjectNode error = (ObjectNode) json.readTree(fixture("generate-error.valid.json"));
    ((ObjectNode) error.get("error")).put("message", "x".repeat(2000));
    responseBody = json.writeValueAsString(error);

    assertThatThrownBy(() -> client().generate(REQUEST))
        .isInstanceOf(GenerationException.class)
        .satisfies(e -> assertThat(e.getMessage()).hasSize(500).startsWith("INVALID_SYNTAX: x"));
  }

  @Test
  void mismatchedLessonGroupsAreRejected() throws IOException {
    ObjectNode response = (ObjectNode) json.readTree(fixture("generate-response.valid.json"));
    ((ArrayNode) response.get("lessons").get(0)).remove(0);
    responseBody = json.writeValueAsString(response);

    assertThatThrownBy(() -> client().generate(REQUEST))
        .isInstanceOf(GenerationException.class)
        .hasMessageContaining("module 1 lesson count");
  }

  @Test
  void nonJsonBodyIsAGenerationException() {
    status = 500;
    responseBody = "<html>oops</html>";

    assertThatThrownBy(() -> client().generate(REQUEST))
        .isInstanceOf(GenerationException.class)
        .hasMessageContaining("HTTP 500 with a non-JSON body");
  }

  @Test
  void slowWorkerTimesOut() throws IOException {
    responseBody = fixture("generate-response.valid.json");
    delay = Duration.ofSeconds(2);

    assertThatThrownBy(() -> client(Duration.ofMillis(200)).generate(REQUEST))
        .isInstanceOf(GenerationException.class)
        .hasMessageContaining("did not answer within");
  }

  @Test
  void unreachableWorkerIsAGenerationException() throws IOException {
    int freePort;
    try (ServerSocket socket = new ServerSocket(0)) {
      freePort = socket.getLocalPort();
    }
    WorkerCourseGenerator unreachable =
        new WorkerCourseGenerator(
            new WorkerProperties(
                URI.create("http://127.0.0.1:" + freePort),
                Duration.ofSeconds(1),
                Duration.ofSeconds(1)),
            json);

    assertThatThrownBy(() -> unreachable.generate(REQUEST))
        .isInstanceOf(GenerationException.class)
        .hasMessage("worker unreachable");
  }
}
