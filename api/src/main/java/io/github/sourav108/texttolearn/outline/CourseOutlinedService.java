package io.github.sourav108.texttolearn.outline;

import io.github.sourav108.texttolearn.cost.LlmCallRecorder;
import io.github.sourav108.texttolearn.course.CourseRepository;
import io.github.sourav108.texttolearn.course.CourseRepository.OutlinedCourse;
import io.github.sourav108.texttolearn.course.CourseRepository.QueuedLesson;
import io.github.sourav108.texttolearn.generation.GenerationProperties;
import io.github.sourav108.texttolearn.job.JobRepository;
import io.github.sourav108.texttolearn.lesson.LessonTasks;
import io.github.sourav108.texttolearn.sse.JobEvent;
import io.github.sourav108.texttolearn.sse.JobEventBus;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.JsonNode;

/**
 * Applies a validated {@code course.outlined} event. Everything happens in one transaction:
 *
 * <ul>
 *   <li>OK: job QUEUED/OUTLINING → GENERATING, modules and lessons inserted (lessons QUEUED), and
 *       one {@code lesson.requested} outbox row per lesson, keyed by lesson id.
 *   <li>FAILED: job → FAILED with the worker's error, course → FAILED (the next request for the
 *       topic retries it).
 * </ul>
 *
 * <p>The job transition is the conditional update that makes the event idempotent: a duplicate or
 * stale event finds the job already past outlining, changes nothing and is ignored.
 */
@Service
public class CourseOutlinedService {

  private static final Logger log = LoggerFactory.getLogger(CourseOutlinedService.class);

  private final JobRepository jobs;
  private final CourseRepository courses;
  private final LessonTasks lessonTasks;
  private final GenerationProperties generation;
  private final JobEventBus bus;

  private final LlmCallRecorder calls;

  public CourseOutlinedService(
      JobRepository jobs,
      CourseRepository courses,
      LessonTasks lessonTasks,
      GenerationProperties generation,
      JobEventBus bus,
      LlmCallRecorder calls) {
    this.calls = calls;
    this.jobs = jobs;
    this.courses = courses;
    this.lessonTasks = lessonTasks;
    this.generation = generation;
    this.bus = bus;
  }

  /** Outcome, for logs and tests. */
  public enum Result {
    FANNED_OUT,
    FAILED,
    IGNORED
  }

  @Transactional
  public Result apply(JsonNode event) {
    UUID jobId = UUID.fromString(event.path("jobId").asString());
    UUID courseId = UUID.fromString(event.path("courseId").asString());
    JsonNode payload = event.path("payload");
    logUsage(jobId, payload.path("usage"));
    calls.record(event); // real calls, whether or not this result still applies

    if ("FAILED".equals(payload.path("status").asString())) {
      JsonNode error = payload.path("error");
      String message = error.path("message").asString("");
      String reason = error.path("class").asString() + (message.isEmpty() ? "" : ": " + message);
      return fail(jobId, courseId, reason);
    }

    JsonNode outline = payload.path("outline");
    String shapeProblem = shapeProblem(outline);
    if (shapeProblem != null) {
      return fail(jobId, courseId, "INVALID_OUTLINE: " + shapeProblem);
    }
    int lessonCount = 0;
    for (JsonNode module : outline.path("modules")) {
      lessonCount += module.path("lessons").size();
    }
    if (!jobs.startGenerating(jobId, courseId, lessonCount)) {
      log.info("ignoring duplicate or stale course.outlined job={} course={}", jobId, courseId);
      return Result.IGNORED;
    }

    bus.publishAfterCommit(new JobEvent.StatusChanged(jobId));
    OutlinedCourse saved = courses.saveOutline(courseId, outline);
    for (QueuedLesson lesson : saved.lessons()) {
      // Attempt 1: saveOutline inserts each lesson QUEUED with attempts = 1.
      lessonTasks.enqueue(
          jobId,
          courseId,
          new LessonTasks.Task(
              lesson.id(),
              0,
              saved.title(),
              saved.promptVersion(),
              lesson.moduleTitle(),
              lesson.moduleObjectives(),
              lesson.title(),
              lesson.siblingTitles()),
          1);
    }
    log.info(
        "course outlined job={} course={} lessons={} (lesson.requested queued)",
        jobId,
        courseId,
        saved.lessons().size());
    return Result.FANNED_OUT;
  }

  private Result fail(UUID jobId, UUID courseId, String reason) {
    if (!jobs.failOutline(jobId, courseId, reason)) {
      log.info("ignoring duplicate or stale course.outlined job={} course={}", jobId, courseId);
      return Result.IGNORED;
    }
    courses.markFailed(courseId);
    bus.publishAfterCommit(new JobEvent.StatusChanged(jobId));
    log.warn("outline failed job={} course={}: {}", jobId, courseId, reason);
    return Result.FAILED;
  }

  /** The contract bounds modules (3–6) and lessons (3–5); the configured bounds may be narrower. */
  private String shapeProblem(JsonNode outline) {
    int modules = outline.path("modules").size();
    if (!generation.modules().contains(modules)) {
      return "module count " + modules + " out of range";
    }
    for (JsonNode module : outline.path("modules")) {
      int lessons = module.path("lessons").size();
      if (!generation.lessonsPerModule().contains(lessons)) {
        return "lesson count " + lessons + " out of range in " + module.path("title").asString();
      }
    }
    return null;
  }

  private static void logUsage(UUID jobId, JsonNode usage) {
    long promptTokens = 0;
    long completionTokens = 0;
    int calls = 0;
    for (JsonNode call : usage.path("calls")) {
      calls++;
      promptTokens += call.path("promptTokens").asLong(0);
      completionTokens += call.path("completionTokens").asLong(0);
    }
    // Per-call accounting (llm_calls) arrives in Milestone 4.
    log.info(
        "outline usage job={} calls={} promptTokens={} completionTokens={}",
        jobId,
        calls,
        promptTokens,
        completionTokens);
  }
}
