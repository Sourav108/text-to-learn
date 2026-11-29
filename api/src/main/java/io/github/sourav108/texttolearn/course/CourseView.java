package io.github.sourav108.texttolearn.course;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

/**
 * Course structure returned by {@code GET /courses/{id}}. Lesson content is not included; it is
 * served per lesson by {@code GET /lessons/{id}}. {@code currentJobId} is the generation job this
 * user should follow; it moves to the new job when a failed course is retried.
 */
public record CourseView(
    UUID id,
    UUID currentJobId,
    String topic,
    String title,
    String description,
    String status,
    int promptVersion,
    OffsetDateTime createdAt,
    List<ModuleView> modules) {

  /** A module and its lesson summaries, in position order. */
  public record ModuleView(
      UUID id,
      int position,
      String title,
      List<String> objectives,
      String videoQuery,
      List<LessonSummary> lessons) {}

  /** A lesson without its content. */
  public record LessonSummary(UUID id, int position, String title, String status) {}
}
