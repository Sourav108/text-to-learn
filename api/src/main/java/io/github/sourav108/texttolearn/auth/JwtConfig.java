package io.github.sourav108.texttolearn.auth;

import java.util.List;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.security.oauth2.core.DelegatingOAuth2TokenValidator;
import org.springframework.security.oauth2.core.OAuth2TokenValidator;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtClaimNames;
import org.springframework.security.oauth2.jwt.JwtClaimValidator;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.oauth2.jwt.JwtValidators;
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder;

/**
 * Validates Auth0 access tokens: RS256 signature against Auth0's JWKS (fetched lazily on the first
 * request, so startup needs no network), plus expiry, issuer and audience.
 */
@Configuration
public class JwtConfig {

  /** Production decoder. The {@code test} profile supplies one backed by a local key instead. */
  @Bean
  @Profile("!test")
  JwtDecoder jwtDecoder(AuthProperties props) {
    NimbusJwtDecoder decoder = NimbusJwtDecoder.withJwkSetUri(props.jwkSetUri()).build();
    decoder.setJwtValidator(validator(props));
    return decoder;
  }

  /** Shared by production and tests, so tests exercise the real validation rules. */
  public static OAuth2TokenValidator<Jwt> validator(AuthProperties props) {
    OAuth2TokenValidator<Jwt> audience =
        new JwtClaimValidator<List<String>>(
            JwtClaimNames.AUD, aud -> aud != null && aud.contains(props.audience()));
    return new DelegatingOAuth2TokenValidator<>(
        JwtValidators.createDefaultWithIssuer(props.issuer()), audience);
  }
}
