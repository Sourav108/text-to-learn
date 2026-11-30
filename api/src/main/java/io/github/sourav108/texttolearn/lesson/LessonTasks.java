package io.github.sourav108.texttolearn.lesson;

import io.github.sourav108.texttolearn.event.EventFactory;
import io.github.sourav108.texttolearn.event.Topics;
import io.github.sourav108.texttolearn.outbox.OutboxRepository;
import java.util.List;
import java.util.UUID;
import org.springframework.stereotype.Component;
import tools.jackson.databind.node.ObjectNode;

/**
 * Queues {@code lesson.requested} tasks through the outbox, keyed by lesson id. Used by the outline
 * fan-out (attempt 1) and the sweeper (re-enqueue, attempt n). Call inside the transaction that
 * makes the lesson QUEUED (or keeps it QUEUED with a new attempt).
 */
@Component
public class LessonTasks {

  /** What the worker needs to generate one lesson (the {@code lesson.requested} payload). */
  public record Task(
      UUID lessonId,
      int revision,
      String courseTitle,
      int promptVersion,
      String moduleTitle,
      List<String> moduleObjectives,
      String lessonTitle,
      List<String> siblingLessonTitles) {

    public Task {
      moduleObjectives = List.copyOf(moduleObjectives);
      siblingLessonTitles = List.copyOf(siblingLessonTitles);
    }
  }

  private final EventFactory events;
  private final OutboxRepository outbox;

  public LessonTasks(EventFactory events, OutboxRepository outbox) {
    this.events = events;
    this.outbox = outbox;
  }

  /**
   * Adds one {@code lesson.requested} to the outbox. {@code attempt} goes in the envelope: it is
   * the lesson's delivery count ({@code lessons.attempts}), which the worker reports and the fake
   * provider uses to roll each delivery separately.
   */
  public void enqueue(UUID jobId, UUID courseId, Task task, int attempt) {
    EventFactory.Envelope env = events.envelope(Topics.LESSON_REQUESTED, jobId, courseId, attempt);
    ObjectNode p = env.payload();
    p.put("lessonId", task.lessonId().toString());
    p.put("courseTitle", task.courseTitle());
    p.put("moduleTitle", task.moduleTitle());
    task.moduleObjectives().forEach(p.putArray("moduleObjectives")::add);
    p.put("lessonTitle", task.lessonTitle());
    task.siblingLessonTitles().forEach(p.putArray("siblingLessonTitles")::add);
    p.put("promptVersion", task.promptVersion());
    p.put("isRegeneration", task.revision() > 0);
    p.put("revision", task.revision());
    outbox.enqueue(Topics.LESSON_REQUESTED, task.lessonId().toString(), env.event());
  }
}
