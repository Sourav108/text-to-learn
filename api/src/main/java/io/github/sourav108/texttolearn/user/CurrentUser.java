package io.github.sourav108.texttolearn.user;

import java.util.UUID;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.stereotype.Component;

/** Maps the validated JWT to the internal user id. */
@Component
public class CurrentUser {

  private final UserRepository users;

  public CurrentUser(UserRepository users) {
    this.users = users;
  }

  public UUID id(Jwt jwt) {
    return users.upsert(jwt.getSubject(), jwt.getClaimAsString("email"));
  }
}
