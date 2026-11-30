package io.github.sourav108.texttolearn.admin;

import java.util.UUID;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * {@code POST /admin/dlq/replay}: re-publishes dead-lettered records to their source topic. Needs
 * the {@code admin:dlq} permission (see SecurityConfig).
 *
 * <ul>
 *   <li>{@code jobId} (optional): only that job's records.
 *   <li>{@code topic} (optional): one source topic or its {@code .dlq} topic; all four otherwise.
 *   <li>{@code dryRun} (default {@code true}): report what would be replayed and change nothing.
 *       Pass {@code dryRun=false} to replay.
 * </ul>
 *
 * Returns every matching record with what was done to it and why; see {@link DlqReplayService}.
 */
@RestController
public class DlqReplayController {

  private final DlqReplayService service;

  public DlqReplayController(DlqReplayService service) {
    this.service = service;
  }

  @PostMapping("/admin/dlq/replay")
  DlqReplayService.Report replay(
      @AuthenticationPrincipal Jwt jwt,
      @RequestParam(required = false) UUID jobId,
      @RequestParam(required = false) String topic,
      @RequestParam(defaultValue = "true") boolean dryRun) {
    return service.replay(jobId, topic, dryRun, jwt.getSubject());
  }
}
