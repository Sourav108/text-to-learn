package io.github.sourav108.texttolearn.course;

import java.util.UUID;

/**
 * Response to {@code POST /courses}. {@code deduplicated} is true when this request started no new
 * generation because the course already existed (ready or in progress).
 */
public record CourseRequestResult(UUID jobId, UUID courseId, boolean deduplicated) {}
