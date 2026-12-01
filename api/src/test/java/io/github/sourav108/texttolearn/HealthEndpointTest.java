package io.github.sourav108.texttolearn;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sourav108.texttolearn.support.Api;
import io.github.sourav108.texttolearn.support.IntegrationTest;
import io.github.sourav108.texttolearn.support.TestJwts;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import tools.jackson.databind.json.JsonMapper;

@IntegrationTest
class HealthEndpointTest {

  @Value("${local.server.port}")
  private int port;

  @Autowired private JsonMapper json;

  private Api api;

  @BeforeEach
  void setUp() {
    api = new Api(port, json);
  }

  @Test
  void healthAndProbesAreUpWithoutAToken() {
    for (String path :
        new String[] {
          "/actuator/health", "/actuator/health/liveness", "/actuator/health/readiness"
        }) {
      var response = api.get(path, null);
      assertThat(response.statusCode()).as(path).isEqualTo(200);
      assertThat(api.body(response).get("status").asString()).as(path).isEqualTo("UP");
    }
  }

  @Test
  void otherActuatorEndpointsAreNotExposed() {
    // Not public, and not exposed even to an authenticated caller.
    assertThat(api.get("/actuator/env", null).statusCode()).isEqualTo(401);
    assertThat(api.get("/actuator/env", TestJwts.valid("auth0|health-test")).statusCode())
        .isEqualTo(404);
  }

  @Test
  void metricsAreNeverServedOnTheSharedPort() {
    // Without a separate management port (compose, tests), nobody gets /actuator/prometheus.
    assertThat(api.get("/actuator/prometheus", TestJwts.valid("auth0|health-test")).statusCode())
        .isEqualTo(403);
  }
}
