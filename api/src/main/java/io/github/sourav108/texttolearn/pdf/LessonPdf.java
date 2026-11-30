package io.github.sourav108.texttolearn.pdf;

import io.github.sourav108.texttolearn.youtube.Video;
import java.util.List;
import tools.jackson.databind.JsonNode;

/**
 * Everything one lesson PDF shows. {@code content} follows contracts/llm/lesson-content (schema
 * version 1). {@code videoSearchUrl} is shown when {@code videos} is empty.
 */
public record LessonPdf(
    String courseTitle,
    int modulePosition,
    String moduleTitle,
    int position,
    JsonNode content,
    String generatedBy,
    List<Video> videos,
    String videoSearchUrl) {}
