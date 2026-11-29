package io.github.sourav108.texttolearn.support;

import io.github.sourav108.texttolearn.auth.AuthProperties;
import io.github.sourav108.texttolearn.auth.JwtConfig;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder;

/** Test-profile decoder: local public key, but the production validators (exp, iss, aud). */
@TestConfiguration(proxyBeanMethods = false)
public class TestJwtConfig {

  @Bean
  JwtDecoder jwtDecoder(AuthProperties props) {
    NimbusJwtDecoder decoder = NimbusJwtDecoder.withPublicKey(TestJwts.publicKey()).build();
    decoder.setJwtValidator(JwtConfig.validator(props));
    return decoder;
  }
}
