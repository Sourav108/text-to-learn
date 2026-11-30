package io.github.sourav108.texttolearn.cost;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Comparator;
import java.util.Optional;
import org.springframework.stereotype.Component;

/** Estimates a call's cost from {@link CostProperties}: the longest matching model prefix wins. */
@Component
public class PriceTable {

  private static final BigDecimal MILLION = BigDecimal.valueOf(1_000_000);

  private final CostProperties props;

  public PriceTable(CostProperties props) {
    this.props = props;
  }

  public Optional<CostProperties.Price> price(String provider, String model) {
    return props.prices().stream()
        .filter(p ->
            p.provider().equals(provider) && model != null && model.startsWith(p.modelPrefix()))
        .max(Comparator.comparingInt(p -> p.modelPrefix().length()));
  }

  /** Estimated USD, or empty when no price matches (the call is reported as unpriced). */
  public Optional<BigDecimal> estimate(
      String provider, String model, long promptTokens, long completionTokens) {
    return price(provider, model)
        .map(p ->
            p.inputPerMtok()
                .multiply(BigDecimal.valueOf(promptTokens))
                .add(p.outputPerMtok().multiply(BigDecimal.valueOf(completionTokens)))
                .divide(MILLION, 8, RoundingMode.HALF_UP));
  }
}
