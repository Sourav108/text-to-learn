package io.github.sourav108.texttolearn.pdf;

import java.io.IOException;
import java.io.UncheckedIOException;
import org.openpdf.text.pdf.PdfReader;
import org.openpdf.text.pdf.parser.PdfTextExtractor;

/** Text of a PDF, page by page, for assertions. */
final class PdfText {

  final int pages;
  final String text;

  PdfText(byte[] pdf) {
    try (PdfReader reader = new PdfReader(pdf)) {
      pages = reader.getNumberOfPages();
      PdfTextExtractor extractor = new PdfTextExtractor(reader);
      StringBuilder sb = new StringBuilder();
      for (int i = 1; i <= pages; i++) {
        sb.append(extractor.getTextFromPage(i)).append('\n');
      }
      text = sb.toString();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** Whitespace collapsed, since extraction breaks lines where the layout wrapped them. */
  String flat() {
    return text.replaceAll("\\s+", " ");
  }

  /** No whitespace at all, for text the layout may wrap at any point. */
  String compact() {
    return text.replaceAll("\\s+", "");
  }
}
