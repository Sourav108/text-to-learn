package io.github.sourav108.texttolearn.user;

import io.github.sourav108.texttolearn.common.UuidV7;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/** Users are created on first authenticated request, keyed by the token subject. */
@Repository
public class UserRepository {

  private final JdbcClient jdbc;

  public UserRepository(JdbcClient jdbc) {
    this.jdbc = jdbc;
  }

  /** Returns the user's id, creating the user if needed. Safe under concurrent first requests. */
  public UUID upsert(String auth0Sub, String email) {
    return jdbc.sql(
            """
            INSERT INTO users (id, auth0_sub, email) VALUES (:id, :sub, :email)
            ON CONFLICT (auth0_sub) DO UPDATE SET email = COALESCE(EXCLUDED.email, users.email)
            RETURNING id
            """)
        .param("id", UuidV7.next())
        .param("sub", auth0Sub)
        .param("email", email)
        .query(UUID.class)
        .single();
  }
}
