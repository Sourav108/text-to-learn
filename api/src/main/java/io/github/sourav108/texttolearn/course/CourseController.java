package io.github.sourav108.texttolearn.course;

import io.github.sourav108.texttolearn.common.ApiException;
import io.github.sourav108.texttolearn.job.StaleJobGuard;
import io.github.sourav108.texttolearn.user.CurrentUser;
import java.net.URI;
import java.util.List;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;

/** Course creation and retrieval. */
@RestController
public class CourseController {

  /** Visible ASCII, 1–255 characters (e.g. a UUID chosen by the client). */
  private static final Pattern IDEMPOTENCY_KEY = Pattern.compile("[\\x21-\\x7E]{1,255}");

  private final CourseService service;
  private final CourseRepository courses;
  private final StaleJobGuard staleJobs;
  private final CurrentUser currentUser;

  public CourseController(
      CourseService service,
      CourseRepository courses,
      StaleJobGuard staleJobs,
      CurrentUser currentUser) {
    this.service = service;
    this.courses = courses;
    this.staleJobs = staleJobs;
    this.currentUser = currentUser;
  }

  /**
   * Requests a course. Returns 202 with the job to follow. A replay with the same Idempotency-Key
   * and body returns the original response; the same key with a different body returns 422.
   */
  @PostMapping("/courses")
  ResponseEntity<CourseRequestResult> create(
      @AuthenticationPrincipal Jwt jwt,
      @RequestHeader(name = "Idempotency-Key", required = false) String idempotencyKey,
      @RequestBody CreateCourseRequest body) {
    if (idempotencyKey == null || !IDEMPOTENCY_KEY.matcher(idempotencyKey).matches()) {
      throw ApiException.badRequest(
          "Idempotency-Key header is required: 1-255 visible ASCII characters");
    }
    CourseRequestResult result =
        service.requestCourse(currentUser.id(jwt), idempotencyKey, body.topic());
    return ResponseEntity.accepted().location(URI.create("/jobs/" + result.jobId())).body(result);
  }

  /** The caller's courses (enrollments), newest first. */
  @GetMapping("/courses")
  List<CourseSummary> list(@AuthenticationPrincipal Jwt jwt) {
    return courses.listForUser(currentUser.id(jwt));
  }

  @GetMapping("/courses/{id}")
  CourseView get(@AuthenticationPrincipal Jwt jwt, @PathVariable UUID id) {
    UUID user = currentUser.id(jwt);
    CourseView course =
        courses.findForUser(id, user).orElseThrow(() -> ApiException.notFound("course"));
    if ("GENERATING".equals(course.status()) && staleJobs.resolve(course.currentJobId())) {
      course = courses.findForUser(id, user).orElseThrow(() -> ApiException.notFound("course"));
    }
    return course;
  }
}
