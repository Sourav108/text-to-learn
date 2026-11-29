package io.github.sourav108.texttolearn.generation;

/**
 * Produces a course. In Milestone 1 the API calls this synchronously. {@link WorkerCourseGenerator}
 * calls the Go worker; {@link StubCourseGenerator} is an offline stand-in for tests.
 */
public interface CourseGenerator {

  /**
   * Generates the outline and every lesson.
   *
   * @throws GenerationException if no valid course could be produced
   */
  GeneratedCourse generate(GenerationRequest request);
}
