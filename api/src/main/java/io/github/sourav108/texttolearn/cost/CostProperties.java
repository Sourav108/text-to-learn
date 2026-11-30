package io.github.sourav108.texttolearn.cost;

import java.math.BigDecimal;
import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * The price table for cost ESTIMATES (USD per 1M tokens, paid-tier list prices). Not billing data:
 * free-tier calls are not billed, and list prices change. See application.yml for sources.
 */
@ConfigurationProperties("ttl.cost")
public record CostProperties(List<Price> prices) {

  /** A price for every model of {@code provider} whose name starts with {@code modelPrefix}. */
  public record Price(
      String provider, String modelPrefix, BigDecimal inputPerMtok, BigDecimal outputPerMtok) {
    public Price {
      if (provider == null
          || modelPrefix == null
          || inputPerMtok == null
          || outputPerMtok == null) {
        throw new IllegalArgumentException(
            "ttl.cost.prices entries need provider, model-prefix, input-per-mtok, output-per-mtok");
      }
      if (inputPerMtok.signum() < 0 || outputPerMtok.signum() < 0) {
        throw new IllegalArgumentException("ttl.cost.prices must not be negative");
      }
    }
  }

  public CostProperties {
    prices = prices == null ? List.of() : List.copyOf(prices);
  }
}
