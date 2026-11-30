package io.github.sourav108.texttolearn.course;

import java.time.OffsetDateTime;
import java.util.UUID;

/**
 * One of the caller's courses, as listed by {@code GET /courses}: no modules, just enough to pick
 * one. {@code title} is null until the outline is stored. Lesson counts are over the course's
 * current lessons (zero before the outline).
 */
public record CourseSummary(
    UUID id,
    UUID currentJobId,
    String topic,
    String title,
    String status,
    int totalLessons,
    int succeededLessons,
    int failedLessons,
    OffsetDateTime enrolledAt) {}
