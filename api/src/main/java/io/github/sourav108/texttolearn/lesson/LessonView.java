package io.github.sourav108.texttolearn.lesson;

import java.time.OffsetDateTime;
import java.util.UUID;
import tools.jackson.databind.JsonNode;

/**
 * One lesson with its content, returned by {@code GET /lessons/{id}}. {@code content} follows
 * contracts/llm/lesson-content at {@code contentSchemaVersion}; both are null until the lesson has
 * SUCCEEDED.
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
    OffsetDateTime updatedAt) {}
