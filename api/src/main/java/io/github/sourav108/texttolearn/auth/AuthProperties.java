package io.github.sourav108.texttolearn.auth;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * JWT settings. For Auth0, {@code issuer} is {@code https://<tenant>.auth0.com/} (trailing slash)
 * and {@code audience} is the API identifier configured in Auth0.
 */
@ConfigurationProperties("ttl.auth")
public record AuthProperties(String issuer, String audience) {

  public AuthProperties {
    if (issuer == null || issuer.isBlank() || audience == null || audience.isBlank()) {
      throw new IllegalArgumentException("ttl.auth.issuer and ttl.auth.audience are required");
    }
  }

  /** Auth0 publishes its signing keys here. */
  public String jwkSetUri() {
    return (issuer.endsWith("/") ? issuer : issuer + "/") + ".well-known/jwks.json";
  }
}
