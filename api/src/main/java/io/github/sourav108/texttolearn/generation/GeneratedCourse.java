package io.github.sourav108.texttolearn.generation;

import java.util.List;
import tools.jackson.databind.JsonNode;

/**
 * A fully generated course: the outline (contracts/llm/course-outline) with each lesson's content
 * (contracts/llm/lesson-content). Positions are list order.
 */
public record GeneratedCourse(String title, String description, List<Module> modules) {

  public GeneratedCourse {
    modules = List.copyOf(modules);
  }

  /** One module of the outline. */
  public record Module(
      String title, List<String> objectives, String videoQuery, List<Lesson> lessons) {
    public Module {
      objectives = List.copyOf(objectives);
      lessons = List.copyOf(lessons);
    }
  }

  /** One lesson and its validated content. */
  public record Lesson(String title, JsonNode content) {}

  public int lessonCount() {
    return modules.stream().mapToInt(m -> m.lessons().size()).sum();
  }
}
