package io.github.sourav108.texttolearn.lesson;

import java.time.OffsetDateTime;
import java.util.UUID;
import tools.jackson.databind.JsonNode;

/**
 * One lesson with its content, returned by {@code GET /lessons/{id}}. {@code content} follows
 * contracts/llm/lesson-content at {@code contentSchemaVersion}; both are null until the lesson has
 * SUCCEEDED. {@code generatedBy} is the provider and model whose output was accepted (null until
 * SUCCEEDED, and for lessons stored before it was recorded).
 */
public record LessonView(
    UUID id,
    UUID courseId,
    UUID moduleId,
    int modulePosition,
    int position,
    String title,
    String status,
    Integer contentSchemaVersion,
    JsonNode content,
    GeneratedBy generatedBy,
    OffsetDateTime updatedAt) {

  /** The LLM provider ({@code gemini}, {@code groq} or {@code fake}) and model that served it. */
  public record GeneratedBy(String provider, String model) {}
}
