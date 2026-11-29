package io.github.sourav108.texttolearn.course;

import io.github.sourav108.texttolearn.common.ApiException;
import io.github.sourav108.texttolearn.common.Hashing;
import io.github.sourav108.texttolearn.common.UuidV7;
import io.github.sourav108.texttolearn.generation.CourseGenerator;
import io.github.sourav108.texttolearn.generation.GeneratedCourse;
import io.github.sourav108.texttolearn.generation.GenerationException;
import io.github.sourav108.texttolearn.generation.GenerationProperties;
import io.github.sourav108.texttolearn.generation.GenerationRequest;
import io.github.sourav108.texttolearn.job.JobRepository;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Handles {@code POST /courses}.
 *
 * <p>One short transaction decides the outcome: create the course and job, join an existing course,
 * or retry a FAILED one. It also records the Idempotency-Key with the response. Generation then
 * runs outside any transaction, because LLM calls are slow. In Milestone 1 it runs synchronously
 * inside the request; Milestone 2 replaces that with the outbox and Kafka.
 */
@Service
public class CourseService {

  private static final Logger log = LoggerFactory.getLogger(CourseService.class);

  private final CourseRepository courses;
  private final EnrollmentRepository enrollments;
  private final IdempotencyRepository idempotency;
  private final JobRepository jobs;
  private final CourseGenerator generator;
  private final GenerationProperties generation;
  private final IdempotencyProperties idempotencyProps;
  private final TransactionTemplate tx;

  public CourseService(
      CourseRepository courses,
      EnrollmentRepository enrollments,
      IdempotencyRepository idempotency,
      JobRepository jobs,
      CourseGenerator generator,
      GenerationProperties generation,
      IdempotencyProperties idempotencyProps,
      TransactionTemplate tx) {
    this.courses = courses;
    this.enrollments = enrollments;
    this.idempotency = idempotency;
    this.jobs = jobs;
    this.generator = generator;
    this.generation = generation;
    this.idempotencyProps = idempotencyProps;
    this.tx = tx;
  }

  public CourseRequestResult requestCourse(UUID userId, String idempotencyKey, String rawTopic) {
    NormalizedTopic topic = TopicNormalizer.normalize(rawTopic);
    byte[] requestHash = Hashing.sha256("topic:" + rawTopic);

    Optional<CourseRequestResult> replay = replay(userId, idempotencyKey, requestHash);
    if (replay.isPresent()) {
      return replay.get();
    }

    Decision decision;
    try {
      decision = tx.execute(status -> decide(userId, idempotencyKey, requestHash, topic));
    } catch (KeyTakenConcurrently e) {
      // A concurrent request with the same key committed first; its transaction is the answer.
      return replay(userId, idempotencyKey, requestHash)
          .orElseThrow(() -> new IllegalStateException("idempotency key vanished", e));
    }

    if (decision.startGeneration()) {
      generate(decision.result(), topic);
    }
    return decision.result();
  }

  private Optional<CourseRequestResult> replay(UUID userId, String key, byte[] requestHash) {
    return idempotency
        .find(userId, key, idempotencyProps.ttl())
        .map(entry -> {
          if (!entry.matches(requestHash)) {
            throw ApiException.unprocessable(
                "Idempotency-Key was already used with a different request body");
          }
          return entry.result();
        });
  }

  private record Decision(CourseRequestResult result, boolean startGeneration) {}

  private Decision decide(UUID userId, String key, byte[] requestHash, NormalizedTopic topic) {
    int pv = generation.promptVersion();
    UUID courseId = UuidV7.next();
    Decision decision;

    if (courses.insertIfAbsent(courseId, topic, pv, userId)) {
      decision = startNewJob(userId, courseId);
    } else {
      CourseRepository.CourseRef existing = courses.lockByTopic(topic.hash(), pv);
      if ("FAILED".equals(existing.status()) && courses.resetFailed(existing.id())) {
        decision = startNewJob(userId, existing.id());
        // Everyone already enrolled follows the new job, not the failed one.
        enrollments.repointCourse(existing.id(), decision.result().jobId());
      } else {
        UUID jobId = jobs.latestCourseJob(existing.id());
        enrollments.enrollIfAbsent(userId, existing.id(), jobId, true);
        decision = new Decision(new CourseRequestResult(jobId, existing.id(), true), false);
      }
    }

    if (!idempotency.claim(userId, key, requestHash, decision.result(), idempotencyProps.ttl())) {
      throw new KeyTakenConcurrently();
    }
    return decision;
  }

  private Decision startNewJob(UUID userId, UUID courseId) {
    UUID jobId = UuidV7.next();
    jobs.insertCourseJob(jobId, userId, courseId);
    enrollments.enrollAsGenerator(userId, courseId, jobId);
    return new Decision(new CourseRequestResult(jobId, courseId, false), true);
  }

  private void generate(CourseRequestResult result, NormalizedTopic topic) {
    UUID jobId = result.jobId();
    UUID courseId = result.courseId();
    if (!jobs.start(jobId)) {
      return;
    }
    try {
      GeneratedCourse course =
          generator.generate(
              new GenerationRequest(
                  topic.display(),
                  topic.norm(),
                  generation.promptVersion(),
                  generation.modules(),
                  generation.lessonsPerModule()));
      checkShape(course);
      tx.executeWithoutResult(status -> {
        courses.saveGenerated(courseId, course);
        jobs.complete(jobId, course.lessonCount());
      });
    } catch (RuntimeException e) {
      String reason =
          e instanceof GenerationException ? e.getMessage() : "internal error during generation";
      log.warn("generation failed job={} course={}", jobId, courseId, e);
      tx.executeWithoutResult(status -> {
        courses.markFailed(courseId);
        jobs.fail(jobId, reason);
      });
    }
  }

  /** Last line of defence; the worker validates content against the contracts in part B. */
  private void checkShape(GeneratedCourse course) {
    if (!generation.modules().contains(course.modules().size())) {
      throw new GenerationException("module count " + course.modules().size() + " out of range");
    }
    for (GeneratedCourse.Module module : course.modules()) {
      if (!generation.lessonsPerModule().contains(module.lessons().size())) {
        throw new GenerationException(
            "lesson count " + module.lessons().size() + " out of range in " + module.title());
      }
    }
  }

  /** Signals that the idempotency claim lost a race; the transaction must roll back. */
  private static final class KeyTakenConcurrently extends RuntimeException {
    private static final long serialVersionUID = 1L;

    KeyTakenConcurrently() {
      super("Idempotency-Key claimed by a concurrent request", null, false, false);
    }
  }
}
