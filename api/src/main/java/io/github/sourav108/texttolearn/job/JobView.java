package io.github.sourav108.texttolearn.job;

import java.time.OffsetDateTime;
import java.util.UUID;

/** Job status returned by {@code GET /jobs/{id}}. */
public record JobView(
    UUID id,
    String kind,
    String status,
    UUID courseId,
    int totalLessons,
    int doneLessons,
    int failedLessons,
    String error,
    OffsetDateTime createdAt,
    OffsetDateTime startedAt,
    OffsetDateTime finishedAt) {}
