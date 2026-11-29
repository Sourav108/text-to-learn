package io.github.sourav108.texttolearn.event;

/**
 * A consumed record that can never be processed as it is: not JSON, the wrong type, or not valid
 * against its contract. Not retried; it goes to the topic's DLQ.
 */
public class InvalidEventException extends RuntimeException {

  private static final long serialVersionUID = 1L;

  public InvalidEventException(String message) {
    super(message);
  }

  /** DLQ header {@code error_class}. */
  public String errorClass() {
    return "INVALID_EVENT";
  }
}
