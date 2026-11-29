package io.github.sourav108.texttolearn.sse;

import io.github.sourav108.texttolearn.common.ApiException;
import io.github.sourav108.texttolearn.job.JobRepository;
import io.github.sourav108.texttolearn.job.StaleJobGuard;
import io.github.sourav108.texttolearn.user.CurrentUser;
import java.util.UUID;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/**
 * {@code GET /jobs/{id}/events}: the job's progress over SSE (see {@link JobStream} for the
 * events). Same visibility as {@code GET /jobs/{id}}: the requester and everyone enrolled in the
 * course; others get 404. Clients send the bearer token with a fetch-based SSE client.
 */
@RestController
public class JobEventsController {

  private final JobRepository jobs;
  private final JobStreams streams;
  private final StaleJobGuard staleJobs;
  private final CurrentUser currentUser;

  public JobEventsController(
      JobRepository jobs, JobStreams streams, StaleJobGuard staleJobs, CurrentUser currentUser) {
    this.jobs = jobs;
    this.streams = streams;
    this.staleJobs = staleJobs;
    this.currentUser = currentUser;
  }

  @GetMapping("/jobs/{id}/events")
  ResponseEntity<SseEmitter> events(@AuthenticationPrincipal Jwt jwt, @PathVariable UUID id) {
    if (jobs.findVisible(id, currentUser.id(jwt)).isEmpty()) {
      throw ApiException.notFound("job");
    }
    // A stuck job past ttl.jobs.max-age is failed now, so its snapshot ends the stream.
    staleJobs.resolve(id);
    return ResponseEntity.ok()
        .contentType(MediaType.TEXT_EVENT_STREAM)
        .header("Cache-Control", "no-cache")
        // Stops nginx-style proxies from buffering the stream.
        .header("X-Accel-Buffering", "no")
        .body(streams.open(id));
  }
}
