package io.github.sourav108.texttolearn.course;

import io.github.sourav108.texttolearn.common.ApiException;
import io.github.sourav108.texttolearn.common.Hashing;
import io.github.sourav108.texttolearn.common.UuidV7;
import io.github.sourav108.texttolearn.event.EventFactory;
import io.github.sourav108.texttolearn.event.Topics;
import io.github.sourav108.texttolearn.generation.GenerationProperties;
import io.github.sourav108.texttolearn.job.JobRepository;
import io.github.sourav108.texttolearn.job.StaleJobGuard;
import io.github.sourav108.texttolearn.outbox.OutboxRepository;
import java.util.Optional;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.node.ObjectNode;

/**
 * Handles {@code POST /courses}.
 *
 * <p>One short transaction decides the outcome: create the course and job, join an existing course,
 * or retry a FAILED one. It also records the Idempotency-Key with the response, and for a new job
 * writes a {@code course.requested} outbox row; the relay publishes it after commit. Generation
 * then runs in the workers, and the client follows the job ({@code GET /jobs/{id}/events}).
 */
@Service
public class CourseService {

  private final CourseRepository courses;
  private final EnrollmentRepository enrollments;
  private final IdempotencyRepository idempotency;
  private final JobRepository jobs;
  private final StaleJobGuard staleJobs;
  private final OutboxRepository outbox;
  private final EventFactory events;
  private final GenerationProperties generation;
  private final IdempotencyProperties idempotencyProps;
  private final TransactionTemplate tx;

  public CourseService(
      CourseRepository courses,
      EnrollmentRepository enrollments,
      IdempotencyRepository idempotency,
      JobRepository jobs,
      StaleJobGuard staleJobs,
      OutboxRepository outbox,
      EventFactory events,
      GenerationProperties generation,
      IdempotencyProperties idempotencyProps,
      TransactionTemplate tx) {
    this.courses = courses;
    this.enrollments = enrollments;
    this.idempotency = idempotency;
    this.jobs = jobs;
    this.staleJobs = staleJobs;
    this.outbox = outbox;
    this.events = events;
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

    try {
      return tx.execute(status -> decide(userId, idempotencyKey, requestHash, topic));
    } catch (KeyTakenConcurrently e) {
      // A concurrent request with the same key committed first; its transaction is the answer.
      return replay(userId, idempotencyKey, requestHash)
          .orElseThrow(() -> new IllegalStateException("idempotency key vanished", e));
    }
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

  private CourseRequestResult decide(
      UUID userId, String key, byte[] requestHash, NormalizedTopic topic) {
    int pv = generation.promptVersion();
    UUID courseId = UuidV7.next();
    CourseRequestResult result;

    if (courses.insertIfAbsent(courseId, topic, pv, userId)) {
      result = startNewJob(userId, courseId, topic);
    } else {
      CourseRepository.CourseRef existing = courses.lockByTopic(topic.hash(), pv);
      String status = existing.status();
      // Joining a stuck generation would hand this user a job that never finishes: past
      // ttl.jobs.max-age it is failed here, in this transaction, and retried below.
      if ("GENERATING".equals(status) && staleJobs.resolve(jobs.latestCourseJob(existing.id()))) {
        status = "FAILED";
      }
      if ("FAILED".equals(status) && courses.resetFailed(existing.id())) {
        result = startNewJob(userId, existing.id(), topic);
        // Everyone already enrolled follows the new job, not the failed one.
        enrollments.repointCourse(existing.id(), result.jobId());
      } else {
        UUID jobId = jobs.latestCourseJob(existing.id());
        enrollments.enrollIfAbsent(userId, existing.id(), jobId, true);
        result = new CourseRequestResult(jobId, existing.id(), true);
      }
    }

    if (!idempotency.claim(userId, key, requestHash, result, idempotencyProps.ttl())) {
      throw new KeyTakenConcurrently();
    }
    return result;
  }

  private CourseRequestResult startNewJob(UUID userId, UUID courseId, NormalizedTopic topic) {
    UUID jobId = UuidV7.next();
    jobs.insertCourseJob(jobId, userId, courseId);
    enrollments.enrollAsGenerator(userId, courseId, jobId);
    outbox.enqueue(
        Topics.COURSE_REQUESTED, courseId.toString(), courseRequested(jobId, courseId, topic));
    return new CourseRequestResult(jobId, courseId, false);
  }

  /** contracts/events/course.requested: no provider choice, which is a worker concern. */
  private ObjectNode courseRequested(UUID jobId, UUID courseId, NormalizedTopic topic) {
    EventFactory.Envelope env = events.envelope(Topics.COURSE_REQUESTED, jobId, courseId, 1);
    ObjectNode p = env.payload();
    p.put("topic", topic.display());
    p.put("topicNorm", topic.norm());
    p.put("promptVersion", generation.promptVersion());
    ObjectNode constraints = p.putObject("constraints");
    constraints
        .putObject("modules")
        .put("min", generation.modules().min())
        .put("max", generation.modules().max());
    constraints
        .putObject("lessonsPerModule")
        .put("min", generation.lessonsPerModule().min())
        .put("max", generation.lessonsPerModule().max());
    return env.event();
  }

  /** Signals that the idempotency claim lost a race; the transaction must roll back. */
  private static final class KeyTakenConcurrently extends RuntimeException {
    private static final long serialVersionUID = 1L;

    KeyTakenConcurrently() {
      super("Idempotency-Key claimed by a concurrent request", null, false, false);
    }
  }
}
