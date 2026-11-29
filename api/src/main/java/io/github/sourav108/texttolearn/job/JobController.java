package io.github.sourav108.texttolearn.job;

import io.github.sourav108.texttolearn.common.ApiException;
import io.github.sourav108.texttolearn.user.CurrentUser;
import java.util.UUID;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;

/** Job status, the polling counterpart of the SSE stream (Milestone 2). */
@RestController
public class JobController {

  private final JobRepository jobs;
  private final StaleJobGuard staleJobs;
  private final CurrentUser currentUser;

  public JobController(JobRepository jobs, StaleJobGuard staleJobs, CurrentUser currentUser) {
    this.jobs = jobs;
    this.staleJobs = staleJobs;
    this.currentUser = currentUser;
  }

  @GetMapping("/jobs/{id}")
  JobView get(@AuthenticationPrincipal Jwt jwt, @PathVariable UUID id) {
    UUID user = currentUser.id(jwt);
    JobView job = jobs.findVisible(id, user).orElseThrow(() -> ApiException.notFound("job"));
    if (staleJobs.resolve(id)) {
      job = jobs.findVisible(id, user).orElseThrow(() -> ApiException.notFound("job"));
    }
    return job;
  }
}
