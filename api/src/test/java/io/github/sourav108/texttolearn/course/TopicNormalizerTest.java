package io.github.sourav108.texttolearn.course;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.sourav108.texttolearn.common.ApiException;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class TopicNormalizerTest {

  private static String norm(String topic) {
    return TopicNormalizer.normalize(topic).norm();
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      value = {
        "Intro to Python          | intro to python",
        "'  intro   TO python  '  | intro to python",
        "Intro to Python!         | intro to python",
        "Intro to Python.         | intro to python",
        "Intro to Python...       | intro to python",
        "“Intro to Python” | intro to python",
        "(Intro to Python)        | intro to python",
        "Newton's laws            | newtons laws",
        "Newton’s laws       | newtons laws",
        "ＰＹＴＨＯＮ | python",
        "C++                      | c++",
        "C#                       | c#",
        "Node.js                  | node.js",
        ".NET                     | .net",
        "Machine-learning basics  | machine-learning basics",
      })
  void normalises(String input, String expected) {
    assertThat(norm(input)).isEqualTo(expected);
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      value = {"C++ | C#", "C++ | C", "C# | C", "Node.js | Node js", ".NET | NET"})
  void keepsTechnicalSymbolsThatChangeMeaning(String a, String b) {
    assertThat(norm(a)).isNotEqualTo(norm(b));
    assertThat(TopicNormalizer.normalize(a).hash())
        .isNotEqualTo(TopicNormalizer.normalize(b).hash());
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "   ", "?!...", "“”", "!!!"})
  void rejectsTopicsWithoutLettersOrDigits(String input) {
    assertThatThrownBy(() -> TopicNormalizer.normalize(input)).isInstanceOf(ApiException.class);
  }

  @org.junit.jupiter.api.Test
  void enforcesTheLengthLimitInCodePoints() {
    assertThat(norm("a".repeat(200))).hasSize(200);
    assertThatThrownBy(() -> TopicNormalizer.normalize("a".repeat(201)))
        .isInstanceOf(ApiException.class);
    // 200 emoji are 400 UTF-16 units but 200 code points: allowed.
    String emoji = "🚀".repeat(199) + "a";
    assertThat(TopicNormalizer.normalize(emoji).display()).isEqualTo(emoji);
  }

  @org.junit.jupiter.api.Test
  void hashIsSha256OfTheNormalisedForm() {
    NormalizedTopic t = TopicNormalizer.normalize("Intro to Python!");
    assertThat(t.hash()).hasSize(32);
    assertThat(t.hash()).isEqualTo(TopicNormalizer.normalize("intro to python").hash());
    assertThat(t.display()).isEqualTo("Intro to Python!");
  }
}
