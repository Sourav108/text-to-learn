package io.github.sourav108.texttolearn;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.sourav108.texttolearn.support.Api;
import io.github.sourav108.texttolearn.support.IntegrationTest;
import io.github.sourav108.texttolearn.support.TestJwts;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.test.context.TestPropertySource;
import tools.jackson.databind.json.JsonMapper;

/**
 * As deployed to k8s: actuator on a management port of its own. Prometheus scrapes it without a
 * token; the public port (the one the ingress routes to) never serves metrics.
 */
@IntegrationTest
@TestPropertySource(properties = "management.server.port=0")
class ManagementPortIT {

  @Value("${local.server.port}")
  private int port;

  @Value("${local.management.port}")
  private int managementPort;

  @Autowired private JsonMapper json;

  @Test
  void prometheusIsOnTheManagementPortOnly() {
    Api management = new Api(managementPort, json);
    var scrape = management.get("/actuator/prometheus", null);
    assertThat(scrape.statusCode()).isEqualTo(200);
    assertThat(scrape.body())
        .contains("ttl_ratelimit_fail_open_total")
        .contains("ttl_sse_fanout_published_total")
        .contains("jvm_memory_used_bytes");
    assertThat(management.get("/actuator/health/readiness", null).statusCode()).isEqualTo(200);
    assertThat(management.get("/actuator/health/liveness", null).statusCode()).isEqualTo(200);

    Api pub = new Api(port, json);
    assertThat(pub.get("/actuator/prometheus", null).statusCode()).isEqualTo(401);
    assertThat(pub.get("/actuator/prometheus", TestJwts.valid("auth0|metrics")).statusCode())
        .isEqualTo(403);
  }

  @Test
  void onlyPrometheusIsOpenOnTheManagementPort() {
    Api management = new Api(managementPort, json);
    assertThat(management.get("/actuator/env", null).statusCode()).isIn(401, 404);
  }
}
