package io.github.sourav108.texttolearn.lesson;

import io.github.sourav108.texttolearn.common.ApiException;
import io.github.sourav108.texttolearn.user.CurrentUser;
import java.util.UUID;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;

/** Serves one lesson's content to users enrolled in its course. */
@RestController
public class LessonController {

  private final LessonRepository lessons;
  private final CurrentUser currentUser;

  public LessonController(LessonRepository lessons, CurrentUser currentUser) {
    this.lessons = lessons;
    this.currentUser = currentUser;
  }

  @GetMapping("/lessons/{id}")
  LessonView get(@AuthenticationPrincipal Jwt jwt, @PathVariable UUID id) {
    return lessons
        .findForUser(id, currentUser.id(jwt))
        .orElseThrow(() -> ApiException.notFound("lesson"));
  }
}
