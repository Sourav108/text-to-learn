package io.github.sourav108.texttolearn.job;

import io.github.sourav108.texttolearn.common.ApiException;
import io.github.sourav108.texttolearn.user.CurrentUser;
import java.util.UUID;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;

/** Job status (the polling counterpart of the SSE stream) and the job's LLM calls. */
@RestController
public class JobController {

  private final JobRepository jobs;
  private final JobCallsRepository calls;
  private final StaleJobGuard staleJobs;
  private final CurrentUser currentUser;

  public JobController(
      JobRepository jobs,
      JobCallsRepository calls,
      StaleJobGuard staleJobs,
      CurrentUser currentUser) {
    this.jobs = jobs;
    this.calls = calls;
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

  /** The job's LLM calls and the provider that served each lesson; see {@link JobCalls}. */
  @GetMapping("/jobs/{id}/calls")
  JobCalls calls(@AuthenticationPrincipal Jwt jwt, @PathVariable UUID id) {
    JobView job =
        jobs.findVisible(id, currentUser.id(jwt)).orElseThrow(() -> ApiException.notFound("job"));
    return calls.load(id, job.courseId());
  }
}
