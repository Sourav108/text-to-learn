package io.github.sourav108.texttolearn.generation;

/**
 * Produces a course. In Milestone 1 the API calls this synchronously; the real implementation is an
 * HTTP client for the Go worker (part B). Until then {@link StubCourseGenerator} is used.
 */
public interface CourseGenerator {

  /**
   * Generates the outline and every lesson.
   *
   * @throws GenerationException if no valid course could be produced
   */
  GeneratedCourse generate(GenerationRequest request);
}
