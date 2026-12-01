package io.github.sourav108.texttolearn.youtube;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.text.Normalizer;
import java.util.Locale;

/** The cache key for a module's {@code videoQuery}, and the search link shown without videos. */
public final class VideoQueries {

  private VideoQueries() {}

  /**
   * NFKC, lowercase, whitespace collapsed and trimmed: wordings that differ only so share a row.
   */
  public static String normalize(String query) {
    String s = Normalizer.normalize(query, Normalizer.Form.NFKC).toLowerCase(Locale.ROOT);
    return s.replaceAll("\\s+", " ").strip();
  }

  /** A YouTube results page for the query; needs no API key or quota. */
  public static String searchUrl(String query) {
    return "https://www.youtube.com/results?search_query="
        + URLEncoder.encode(query.strip(), StandardCharsets.UTF_8);
  }
}
