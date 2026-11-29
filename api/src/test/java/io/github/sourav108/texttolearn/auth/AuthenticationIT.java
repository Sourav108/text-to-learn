package io.github.sourav108.texttolearn.auth;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sourav108.texttolearn.support.Api;
import io.github.sourav108.texttolearn.support.IntegrationTest;
import io.github.sourav108.texttolearn.support.TestJwts;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import tools.jackson.databind.json.JsonMapper;

@IntegrationTest
class AuthenticationIT {

  @Value("${local.server.port}")
  private int port;

  @Autowired private JsonMapper json;

  private Api api;
  private final String path = "/courses/" + UUID.randomUUID();

  @BeforeEach
  void setUp() {
    api = new Api(port, json);
  }

  @Test
  void requestsWithoutATokenAreRejected() {
    assertThat(api.get(path, null).statusCode()).isEqualTo(401);
    assertThat(api.postCourse(null, "k1", "Kafka").statusCode()).isEqualTo(401);
  }

  @ParameterizedTest
  @ValueSource(strings = {"wrong-audience", "wrong-issuer", "expired", "unknown-key", "garbage"})
  void invalidTokensAreRejected(String kind) {
    String sub = "auth0|" + kind;
    String token =
        switch (kind) {
          case "wrong-audience" -> TestJwts.withAudience(sub, "https://some-other-api");
          case "wrong-issuer" -> TestJwts.withIssuer(sub, "https://evil.example/");
          case "expired" -> TestJwts.expired(sub);
          case "unknown-key" -> TestJwts.signedByUnknownKey(sub);
          default -> "not.a.jwt";
        };
    assertThat(api.get(path, token).statusCode()).isEqualTo(401);
  }

  @Test
  void validTokenIsAccepted() {
    // Authenticated, and no handler exists for the path yet.
    assertThat(api.get(path, TestJwts.valid("auth0|" + UUID.randomUUID())).statusCode())
        .isEqualTo(404);
  }
}
