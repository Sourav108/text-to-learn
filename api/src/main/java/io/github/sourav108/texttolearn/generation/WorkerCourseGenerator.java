package io.github.sourav108.texttolearn.generation;

import java.io.IOException;
import java.net.ConnectException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.util.ArrayList;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * Calls the Go worker's {@code POST /v1/generate} (contracts/http/generate-*) and maps the result
 * to a {@link GeneratedCourse}. The worker validates every LLM output against the full contracts,
 * so this class only checks that the response has the agreed shape. Selected with {@code
 * ttl.generator.mode=worker}.
 */
@Component
@ConditionalOnProperty(name = "ttl.generator.mode", havingValue = "worker")
public class WorkerCourseGenerator implements CourseGenerator {

  private static final Logger log = LoggerFactory.getLogger(WorkerCourseGenerator.class);

  /** Keeps job error messages short; the worker's full message is logged. */
  private static final int MAX_REASON_LENGTH = 500;

  private final HttpClient http;
  private final URI generateUri;
  private final WorkerProperties props;
  private final JsonMapper json;

  public WorkerCourseGenerator(WorkerProperties props, JsonMapper json) {
    this.props = props;
    this.json = json;
    this.generateUri = props.baseUrl().resolve("/v1/generate");
    this.http =
        HttpClient.newBuilder()
            .connectTimeout(props.connectTimeout())
            .version(HttpClient.Version.HTTP_1_1)
            .build();
  }

  @Override
  public GeneratedCourse generate(GenerationRequest request) {
    HttpRequest httpRequest =
        HttpRequest.newBuilder(generateUri)
            .timeout(props.readTimeout())
            .header("Content-Type", "application/json")
            .header("Accept", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(json.writeValueAsString(body(request))))
            .build();

    HttpResponse<String> response;
    try {
      response = http.send(httpRequest, HttpResponse.BodyHandlers.ofString());
    } catch (HttpTimeoutException e) {
      throw new GenerationException("worker did not answer within " + props.readTimeout(), e);
    } catch (ConnectException e) {
      throw new GenerationException("worker unreachable", e);
    } catch (IOException e) {
      throw new GenerationException("worker call failed: " + e.getMessage(), e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new GenerationException("interrupted while waiting for the worker", e);
    }

    JsonNode root;
    try {
      root = json.readTree(response.body());
    } catch (JacksonException e) {
      throw new GenerationException(
          "worker returned HTTP " + response.statusCode() + " with a non-JSON body", e);
    }
    logUsage(request, response.statusCode(), root.path("usage"));

    if (response.statusCode() != 200) {
      throw failure(response.statusCode(), root);
    }
    return toCourse(root);
  }

  private ObjectNode body(GenerationRequest request) {
    ObjectNode body = json.createObjectNode();
    body.put("topic", request.topic());
    body.put("topicNorm", request.topicNorm());
    body.put("promptVersion", request.promptVersion());
    ObjectNode constraints = body.putObject("constraints");
    constraints
        .putObject("modules")
        .put("min", request.modules().min())
        .put("max", request.modules().max());
    constraints
        .putObject("lessonsPerModule")
        .put("min", request.lessonsPerModule().min())
        .put("max", request.lessonsPerModule().max());
    return body;
  }

  private static GenerationException failure(int status, JsonNode root) {
    JsonNode error = root.path("error");
    String errorClass = error.path("class").asString("UNKNOWN");
    String message = error.path("message").asString("");
    log.warn("worker generation failed: HTTP {} {} {}", status, errorClass, message);
    String reason = errorClass + (message.isEmpty() ? "" : ": " + message);
    if (reason.length() > MAX_REASON_LENGTH) {
      reason = reason.substring(0, MAX_REASON_LENGTH - 3) + "...";
    }
    return new GenerationException(reason);
  }

  /** lessons[m][l] is the content of outline.modules[m].lessons[l]. */
  private static GeneratedCourse toCourse(JsonNode root) {
    JsonNode outline = root.path("outline");
    JsonNode outlineModules = outline.path("modules");
    JsonNode lessons = root.path("lessons");
    if (!outlineModules.isArray() || !lessons.isArray()) {
      throw new GenerationException("worker response is missing outline.modules or lessons");
    }
    if (outlineModules.size() != lessons.size()) {
      throw new GenerationException(
          "worker response has "
              + outlineModules.size()
              + " modules but "
              + lessons.size()
              + " lesson groups");
    }

    List<GeneratedCourse.Module> modules = new ArrayList<>();
    for (int m = 0; m < outlineModules.size(); m++) {
      JsonNode module = outlineModules.get(m);
      JsonNode titles = module.path("lessons");
      JsonNode contents = lessons.get(m);
      if (!titles.isArray() || !contents.isArray() || titles.size() != contents.size()) {
        throw new GenerationException(
            "worker response: module " + (m + 1) + " lesson count does not match its content");
      }
      List<GeneratedCourse.Lesson> moduleLessons = new ArrayList<>();
      for (int l = 0; l < titles.size(); l++) {
        moduleLessons.add(
            new GeneratedCourse.Lesson(
                requiredText(titles.get(l), "title", m, l), contents.get(l)));
      }
      List<String> objectives = new ArrayList<>();
      module.path("objectives").forEach(o -> objectives.add(o.asString()));
      modules.add(
          new GeneratedCourse.Module(
              requiredText(module, "title", m, -1),
              objectives,
              requiredText(module, "videoQuery", m, -1),
              moduleLessons));
    }
    return new GeneratedCourse(
        requiredText(outline, "title", -1, -1),
        requiredText(outline, "description", -1, -1),
        modules);
  }

  private static String requiredText(JsonNode node, String field, int m, int l) {
    JsonNode value = node.path(field);
    if (!value.isString()) {
      String where =
          m < 0 ? "outline" : l < 0 ? "module " + (m + 1) : "lesson " + (m + 1) + "." + (l + 1);
      throw new GenerationException("worker response: " + where + " has no " + field);
    }
    return value.asString();
  }

  private static void logUsage(GenerationRequest request, int status, JsonNode usage) {
    long promptTokens = 0;
    long completionTokens = 0;
    int calls = 0;
    for (JsonNode call : usage.path("calls")) {
      calls++;
      promptTokens += call.path("promptTokens").asLong(0);
      completionTokens += call.path("completionTokens").asLong(0);
    }
    // Per-call accounting (llm_calls) arrives in Milestone 4.
    log.info(
        "worker generate topicNorm={} status={} calls={} promptTokens={} completionTokens={}",
        request.topicNorm(),
        status,
        calls,
        promptTokens,
        completionTokens);
  }
}
