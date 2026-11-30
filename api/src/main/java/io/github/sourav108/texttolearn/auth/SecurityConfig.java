package io.github.sourav108.texttolearn.auth;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationConverter;
import org.springframework.security.oauth2.server.resource.authentication.JwtGrantedAuthoritiesConverter;
import org.springframework.security.web.SecurityFilterChain;

/**
 * Stateless bearer-token API. Only health probes are public. {@code /admin/**} needs the {@code
 * admin:dlq} permission: Auth0 RBAC puts a user's API permissions in the token's {@code
 * permissions} claim (with "Add Permissions in the Access Token" turned on for the API).
 */
@Configuration
public class SecurityConfig {

  /** The permission that allows {@code /admin/**} (DLQ replay). */
  public static final String ADMIN_DLQ = "admin:dlq";

  @Bean
  SecurityFilterChain api(HttpSecurity http) throws Exception {
    http.authorizeHttpRequests(auth ->
            auth.requestMatchers("/actuator/health", "/actuator/health/**")
                .permitAll()
                .requestMatchers("/admin/**")
                .hasAuthority(ADMIN_DLQ)
                .anyRequest()
                .authenticated())
        .oauth2ResourceServer(
            oauth -> oauth.jwt(jwt -> jwt.jwtAuthenticationConverter(authentication())))
        .sessionManagement(s -> s.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
        .csrf(csrf -> csrf.disable());
    return http.build();
  }

  /** Authorities: the usual {@code SCOPE_*} from {@code scope}, plus {@code permissions} as-is. */
  static JwtAuthenticationConverter authentication() {
    JwtGrantedAuthoritiesConverter scopes = new JwtGrantedAuthoritiesConverter();
    JwtAuthenticationConverter converter = new JwtAuthenticationConverter();
    converter.setJwtGrantedAuthoritiesConverter(jwt -> {
      Collection<GrantedAuthority> out = new ArrayList<>(scopes.convert(jwt));
      permissions(jwt).forEach(p -> out.add(new SimpleGrantedAuthority(p)));
      return out;
    });
    return converter;
  }

  private static List<String> permissions(Jwt jwt) {
    List<String> list = jwt.getClaimAsStringList("permissions");
    return list == null ? List.of() : list;
  }
}
