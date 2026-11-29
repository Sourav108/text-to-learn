package io.github.sourav108.texttolearn.course;

import io.github.sourav108.texttolearn.common.ApiException;
import io.github.sourav108.texttolearn.common.Hashing;
import java.text.Normalizer;
import java.util.Locale;
import java.util.regex.Pattern;

/**
 * Lexical topic normalisation for course dedupe.
 *
 * <p>NFKC, lowercase, apostrophes removed, sentence punctuation (quotes, brackets, {@code ! ? , ;
 * :}) turned into spaces, whitespace collapsed, trailing dots removed. Symbols that change meaning
 * in technical topics are kept on purpose, so "C++", "C#" and "C" stay distinct, as do "Node.js"
 * and "Node js".
 */
public final class TopicNormalizer {

  public static final int MAX_LENGTH = 200;

  private static final Pattern WHITESPACE =
      Pattern.compile("\\s+", Pattern.UNICODE_CHARACTER_CLASS);
  private static final Pattern APOSTROPHES = Pattern.compile("['‘’ʼ`]");
  private static final Pattern SENTENCE_PUNCTUATION =
      Pattern.compile("[\\p{Ps}\\p{Pe}\\p{Pi}\\p{Pf}\"!?,;:¡¿]");
  private static final Pattern TRAILING_DOTS = Pattern.compile("[.\\s]+$");
  private static final Pattern LETTER_OR_DIGIT = Pattern.compile("[\\p{L}\\p{N}]");

  private TopicNormalizer() {}

  public static NormalizedTopic normalize(String raw) {
    if (raw == null) {
      throw ApiException.badRequest("topic is required");
    }
    String display = WHITESPACE.matcher(raw.strip()).replaceAll(" ");
    if (display.isEmpty()) {
      throw ApiException.badRequest("topic must not be blank");
    }
    if (display.codePointCount(0, display.length()) > MAX_LENGTH) {
      throw ApiException.badRequest("topic must be at most " + MAX_LENGTH + " characters");
    }

    String norm = Normalizer.normalize(display, Normalizer.Form.NFKC).toLowerCase(Locale.ROOT);
    norm = APOSTROPHES.matcher(norm).replaceAll("");
    norm = SENTENCE_PUNCTUATION.matcher(norm).replaceAll(" ");
    norm = WHITESPACE.matcher(norm).replaceAll(" ").strip();
    norm = TRAILING_DOTS.matcher(norm).replaceAll("");

    if (!LETTER_OR_DIGIT.matcher(norm).find()) {
      throw ApiException.badRequest("topic must contain a letter or digit");
    }
    if (norm.codePointCount(0, norm.length()) > MAX_LENGTH) {
      // NFKC can expand some characters (e.g. ligatures and squared CJK forms).
      throw ApiException.badRequest("topic is too long after normalisation");
    }
    return new NormalizedTopic(display, norm, Hashing.sha256(norm));
  }
}
