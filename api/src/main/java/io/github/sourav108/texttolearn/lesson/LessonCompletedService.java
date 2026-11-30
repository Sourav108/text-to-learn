package io.github.sourav108.texttolearn.lesson;

import io.github.sourav108.texttolearn.cost.LlmCallRecorder;
import io.github.sourav108.texttolearn.course.CourseRepository;
import io.github.sourav108.texttolearn.event.InvalidEventException;
import io.github.sourav108.texttolearn.job.JobRepository;
import io.github.sourav108.texttolearn.job.JobRepository.Progress;
import io.github.sourav108.texttolearn.sse.JobEvent;
import io.github.sourav108.texttolearn.sse.JobEventBus;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Applies a validated {@code lesson.completed} event in one transaction:
 *
 * <ol>
 *   <li>The lesson QUEUED → SUCCEEDED (content stored) or FAILED (error stored), conditional on its
 *       course and revision. If no row changes, the event is a duplicate or stale and is ignored:
 *       nothing else happens, so redelivery is harmless.
 *   <li>The job's {@code done_lessons} or {@code failed_lessons} goes up by one, only for a
 *       GENERATING job of that course.
 *   <li>When every lesson is in, the job finishes: COMPLETED (none failed), PARTIAL (some failed,
 *       some succeeded) or FAILED (all failed); the course becomes READY, PARTIAL or FAILED. A
 *       FAILED course is retried by the next request for its topic; a PARTIAL one is kept, and its
 *       failed lessons wait for regeneration (Milestone 3+).
 * </ol>
 *
 * SSE streams are told after commit.
 */
@Service
public class LessonCompletedService {

  private static final Logger log = LoggerFactory.getLogger(LessonCompletedService.class);

  private final LessonRepository lessons;
  private final JobRepository jobs;
  private final CourseRepository courses;
  private final JobEventBus bus;
  private final JsonMapper json;

  private final LlmCallRecorder calls;

  public LessonCompletedService(
      LessonRepository lessons,
      JobRepository jobs,
      CourseRepository courses,
      JobEventBus bus,
      JsonMapper json,
      LlmCallRecorder calls) {
    this.calls = calls;
    this.lessons = lessons;
    this.jobs = jobs;
    this.courses = courses;
    this.bus = bus;
    this.json = json;
  }

  /** Outcome, for logs and tests. */
  public enum Result {
    APPLIED,
    FINISHED,
    IGNORED
  }

  @Transactional
  public Result apply(JsonNode event) {
    UUID jobId = UUID.fromString(event.path("jobId").asString());
    UUID courseId = UUID.fromString(event.path("courseId").asString());
    JsonNode payload = event.path("payload");
    UUID lessonId = UUID.fromString(payload.path("lessonId").asString());
    int revision = payload.path("revision").asInt();
    boolean succeeded = "SUCCEEDED".equals(payload.path("status").asString());
    logUsage(jobId, lessonId, payload.path("usage"));
    calls.record(event); // real calls, whether or not this result still applies

    boolean changed;
    if (succeeded) {
      int csv = payload.path("contentSchemaVersion").asInt();
      if (csv != LessonRepository.CONTENT_SCHEMA_VERSION) {
        // Like an unknown envelope version: this code cannot store it, retrying cannot help.
        throw new InvalidEventException(
            "contentSchemaVersion "
                + csv
                + " is not supported (supported: "
                + LessonRepository.CONTENT_SCHEMA_VERSION
                + ")");
      }
      changed =
          lessons.markSucceeded(
              lessonId,
              courseId,
              revision,
              json.writeValueAsString(payload.path("content")),
              csv,
              generatedBy(payload.path("usage")));
    } else {
      JsonNode error = payload.path("error");
      String message = error.path("message").asString("");
      changed =
          lessons.markFailed(
              lessonId,
              courseId,
              revision,
              error.path("class").asString() + (message.isEmpty() ? "" : ": " + message));
    }
    if (!changed) {
      log.info(
          "ignoring duplicate or stale lesson.completed job={} lesson={} revision={}",
          jobId,
          lessonId,
          revision);
      return Result.IGNORED;
    }
    return countResult(jobId, courseId, lessonId, succeeded);
  }

  /**
   * Counts a lesson result that was just stored (the lesson's own conditional update changed a
   * row), tells SSE streams, and finishes the job and course once every lesson is in. Must run in
   * the transaction that stored the result: {@code lesson.completed} here, the sweeper's FAILED
   * lessons in {@link LessonSweeper}.
   */
  @Transactional(propagation = Propagation.MANDATORY)
  public Result countResult(UUID jobId, UUID courseId, UUID lessonId, boolean succeeded) {
    Optional<Progress> counted = jobs.countLessonResult(jobId, courseId, succeeded);
    if (counted.isEmpty()) {
      // The lesson is stored, but its job is not generating (e.g. a different job's result).
      log.warn("lesson stored but job {} is not GENERATING for course {}", jobId, courseId);
      return Result.APPLIED;
    }
    Progress p = counted.get();
    bus.publishAfterCommit(
        new JobEvent.LessonFinished(
            jobId,
            lessonId,
            succeeded ? "SUCCEEDED" : "FAILED",
            p.totalLessons(),
            p.doneLessons(),
            p.failedLessons()));
    if (!p.allIn()) {
      return Result.APPLIED;
    }
    return finish(jobId, courseId, p);
  }

  private Result finish(UUID jobId, UUID courseId, Progress p) {
    String jobStatus;
    String courseStatus;
    String error = null;
    if (p.failedLessons() == 0) {
      jobStatus = "COMPLETED";
      courseStatus = "READY";
    } else if (p.doneLessons() == 0) {
      jobStatus = "FAILED";
      courseStatus = "FAILED";
      error = "all " + p.totalLessons() + " lessons failed";
    } else {
      jobStatus = "PARTIAL";
      courseStatus = "PARTIAL";
      error = p.failedLessons() + " of " + p.totalLessons() + " lessons failed";
    }
    if (!jobs.finish(jobId, jobStatus, error)) {
      return Result.APPLIED;
    }
    courses.finish(courseId, courseStatus);
    bus.publishAfterCommit(new JobEvent.StatusChanged(jobId));
    log.info(
        "job finished job={} course={} status={} done={} failed={}",
        jobId,
        courseId,
        jobStatus,
        p.doneLessons(),
        p.failedLessons());
    return Result.FINISHED;
  }

  /**
   * The provider and model whose output was accepted: the last call with outcome OK. Earlier calls
   * may be another provider's (rate limited, out of quota, or invalid output before a failover).
   */
  static LessonView.GeneratedBy generatedBy(JsonNode usage) {
    LessonView.GeneratedBy found = null;
    for (JsonNode call : usage.path("calls")) {
      if ("OK".equals(call.path("outcome").asString(""))) {
        found =
            new LessonView.GeneratedBy(
                call.path("provider").asString(), call.path("model").asString());
      }
    }
    return found;
  }

  private static void logUsage(UUID jobId, UUID lessonId, JsonNode usage) {
    long promptTokens = 0;
    long completionTokens = 0;
    int calls = 0;
    for (JsonNode call : usage.path("calls")) {
      calls++;
      promptTokens += call.path("promptTokens").asLong(0);
      completionTokens += call.path("completionTokens").asLong(0);
    }
    // Per-call accounting (llm_calls) arrives in Milestone 4.
    log.debug(
        "lesson usage job={} lesson={} calls={} promptTokens={} completionTokens={}",
        jobId,
        lessonId,
        calls,
        promptTokens,
        completionTokens);
  }
}
