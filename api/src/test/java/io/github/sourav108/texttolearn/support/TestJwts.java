package io.github.sourav108.texttolearn.support;

import com.nimbusds.jose.JOSEException;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jose.jwk.RSAKey;
import com.nimbusds.jose.jwk.gen.RSAKeyGenerator;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import java.security.interfaces.RSAPublicKey;
import java.time.Instant;
import java.util.Date;
import java.util.List;

/**
 * Mints RS256 tokens with a key pair generated once per test JVM. The test profile's JwtDecoder
 * trusts {@link #publicKey()}, so no Auth0 tenant is involved.
 */
public final class TestJwts {

  public static final String ISSUER = "https://test-issuer.text-to-learn.test/";
  public static final String AUDIENCE = "https://api.text-to-learn.test";

  private static final RSAKey TRUSTED = generate("trusted");
  private static final RSAKey UNTRUSTED = generate("untrusted");

  private TestJwts() {}

  public static RSAPublicKey publicKey() {
    try {
      return TRUSTED.toRSAPublicKey();
    } catch (JOSEException e) {
      throw new IllegalStateException(e);
    }
  }

  /** A valid token for {@code subject}. */
  public static String valid(String subject) {
    return mint(subject, ISSUER, AUDIENCE, Instant.now().plusSeconds(600), true);
  }

  /** A valid token whose {@code permissions} claim (Auth0 RBAC) lists {@code permissions}. */
  public static String withPermissions(String subject, String... permissions) {
    return mint(
        subject, ISSUER, AUDIENCE, Instant.now().plusSeconds(600), true, List.of(permissions));
  }

  public static String withAudience(String subject, String audience) {
    return mint(subject, ISSUER, audience, Instant.now().plusSeconds(600), true);
  }

  public static String withIssuer(String subject, String issuer) {
    return mint(subject, issuer, AUDIENCE, Instant.now().plusSeconds(600), true);
  }

  public static String expired(String subject) {
    // Beyond the decoder's default 60s clock skew.
    return mint(subject, ISSUER, AUDIENCE, Instant.now().minusSeconds(300), true);
  }

  public static String signedByUnknownKey(String subject) {
    return mint(subject, ISSUER, AUDIENCE, Instant.now().plusSeconds(600), false);
  }

  private static String mint(
      String subject, String issuer, String audience, Instant expiresAt, boolean trusted) {
    return mint(subject, issuer, audience, expiresAt, trusted, null);
  }

  private static String mint(
      String subject,
      String issuer,
      String audience,
      Instant expiresAt,
      boolean trusted,
      List<String> permissions) {
    RSAKey key = trusted ? TRUSTED : UNTRUSTED;
    JWTClaimsSet.Builder builder =
        new JWTClaimsSet.Builder()
            .subject(subject)
            .issuer(issuer)
            .audience(audience)
            .issueTime(Date.from(Instant.now().minusSeconds(900)))
            .expirationTime(Date.from(expiresAt));
    if (permissions != null) {
      builder.claim("permissions", permissions);
    }
    JWTClaimsSet claims = builder.build();
    SignedJWT jwt =
        new SignedJWT(
            new JWSHeader.Builder(JWSAlgorithm.RS256).keyID(key.getKeyID()).build(), claims);
    try {
      jwt.sign(new RSASSASigner(key));
    } catch (JOSEException e) {
      throw new IllegalStateException(e);
    }
    return jwt.serialize();
  }

  private static RSAKey generate(String keyId) {
    try {
      return new RSAKeyGenerator(2048).keyID(keyId).generate();
    } catch (JOSEException e) {
      throw new IllegalStateException(e);
    }
  }
}
