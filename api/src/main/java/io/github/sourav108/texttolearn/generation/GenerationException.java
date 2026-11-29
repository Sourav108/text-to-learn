package io.github.sourav108.texttolearn.generation;

/** Generation failed; the job and course are marked FAILED with this message. */
public class GenerationException extends RuntimeException {

  private static final long serialVersionUID = 1L;

  public GenerationException(String message) {
    super(message);
  }

  public GenerationException(String message, Throwable cause) {
    super(message, cause);
  }
}
