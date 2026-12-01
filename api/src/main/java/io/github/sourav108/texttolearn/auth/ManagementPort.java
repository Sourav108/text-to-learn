package io.github.sourav108.texttolearn.auth;

import jakarta.servlet.http.HttpServletRequest;
import org.springframework.boot.web.server.context.WebServerInitializedEvent;
import org.springframework.context.ApplicationListener;
import org.springframework.stereotype.Component;

/**
 * The port of the separate management server, when {@code management.server.port} starts one (k8s
 * does, so Prometheus can scrape a port the ingress never routes to). Without one, actuator shares
 * the public port and {@link #isManagementRequest} is always false.
 */
@Component
public class ManagementPort implements ApplicationListener<WebServerInitializedEvent> {

  private volatile int port = -1;

  @Override
  public void onApplicationEvent(WebServerInitializedEvent event) {
    if ("management".equals(event.getApplicationContext().getServerNamespace())) {
      port = event.getWebServer().getPort();
    }
  }

  /** True for a request that arrived on the separate management server. */
  public boolean isManagementRequest(HttpServletRequest request) {
    int p = port;
    return p > 0 && request.getLocalPort() == p;
  }
}
