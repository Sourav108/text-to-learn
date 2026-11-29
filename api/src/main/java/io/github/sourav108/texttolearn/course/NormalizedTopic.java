package io.github.sourav108.texttolearn.course;

/**
 * A topic as typed (whitespace collapsed), its normalised form, and SHA-256 of the normalised form,
 * which is the course dedupe key together with the prompt version.
 */
public record NormalizedTopic(String display, String norm, byte[] hash) {

  public NormalizedTopic {
    hash = hash.clone();
  }

  @Override
  public byte[] hash() {
    return hash.clone();
  }
}
