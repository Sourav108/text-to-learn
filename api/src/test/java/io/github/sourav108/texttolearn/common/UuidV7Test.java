package io.github.sourav108.texttolearn.common;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.HashSet;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class UuidV7Test {

  @Test
  void hasVersion7AndTheRfcVariant() {
    UUID id = UuidV7.next();
    assertThat(id.version()).isEqualTo(7);
    assertThat(id.variant()).isEqualTo(2);
  }

  @Test
  void encodesTheTimestampInTheTop48Bits() {
    long millis = 1_764_400_000_000L;
    assertThat(UuidV7.at(millis).getMostSignificantBits() >>> 16).isEqualTo(millis);
  }

  @Test
  void sortsByCreationTimeAcrossMilliseconds() {
    UUID earlier = UuidV7.at(1_000L);
    UUID later = UuidV7.at(1_001L);
    // UUID.compareTo is signed; compare the unsigned timestamp bits as Postgres does.
    assertThat(
            Long.compareUnsigned(earlier.getMostSignificantBits(), later.getMostSignificantBits()))
        .isNegative();
    assertThat(earlier.toString().compareTo(later.toString())).isNegative();
  }

  @Test
  void isUnique() {
    Set<UUID> ids = new HashSet<>();
    for (int i = 0; i < 10_000; i++) {
      ids.add(UuidV7.next());
    }
    assertThat(ids).hasSize(10_000);
  }
}
