package io.github.sourav108.texttolearn.cost;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.util.List;
import org.junit.jupiter.api.Test;

class PriceTableTest {

  private final PriceTable table =
      new PriceTable(
          new CostProperties(
              List.of(
                  new CostProperties.Price(
                      "gemini",
                      "gemini-3.1-flash-lite",
                      new BigDecimal("0.25"),
                      new BigDecimal("1.50")),
                  new CostProperties.Price(
                      "gemini", "gemini-3.1", new BigDecimal("9"), new BigDecimal("9")),
                  new CostProperties.Price(
                      "groq",
                      "openai/gpt-oss-20b",
                      new BigDecimal("0.075"),
                      new BigDecimal("0.30")))));

  @Test
  void theLongestMatchingPrefixOfTheSameProviderPricesTheCall() {
    // 1,000 in at $0.25/M + 2,000 out at $1.50/M = $0.00025 + $0.003
    assertThat(table.estimate("gemini", "gemini-3.1-flash-lite-preview-09", 1000, 2000))
        .contains(new BigDecimal("0.00325000"));
    assertThat(table.estimate("gemini", "gemini-3.1-pro", 1_000_000, 0))
        .contains(new BigDecimal("9.00000000"));
    assertThat(table.estimate("groq", "openai/gpt-oss-20b", 4000, 0))
        .contains(new BigDecimal("0.00030000"));
  }

  @Test
  void noMatchIsUnpricedNotFree() {
    assertThat(table.estimate("groq", "gemini-3.1-flash-lite", 1000, 1000)).isEmpty();
    assertThat(table.estimate("gemini", "gemini-2.5-flash", 1000, 1000)).isEmpty();
    assertThat(table.estimate("gemini", null, 1000, 1000)).isEmpty();
  }
}
