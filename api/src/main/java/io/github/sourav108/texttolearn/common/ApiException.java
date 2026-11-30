package io.github.sourav108.texttolearn.common;

import java.time.Duration;
import org.springframework.http.HttpStatus;

/** An error that maps to one HTTP status and is safe to show to the client. */
public class ApiException extends RuntimeException {

  private static final long serialVersionUID = 1L;

  private final HttpStatus status;
  private final Duration retryAfter;

  public ApiException(HttpStatus status, String message) {
    this(status, message, null);
  }

  private ApiException(HttpStatus status, String message, Duration retryAfter) {
    super(message);
    this.status = status;
    this.retryAfter = retryAfter;
  }

  public HttpStatus status() {
    return status;
  }

  /** For 429: how long until the client may retry (sent as {@code Retry-After}), else null. */
  public Duration retryAfter() {
    return retryAfter;
  }

  /** 429 with a {@code Retry-After} of {@code retryAfter} (rounded up to whole seconds). */
  public static ApiException tooManyRequests(String message, Duration retryAfter) {
    return new ApiException(HttpStatus.TOO_MANY_REQUESTS, message, retryAfter);
  }

  public static ApiException notFound(String what) {
    return new ApiException(HttpStatus.NOT_FOUND, what + " not found");
  }

  public static ApiException badRequest(String message) {
    return new ApiException(HttpStatus.BAD_REQUEST, message);
  }

  public static ApiException unprocessable(String message) {
    return new ApiException(HttpStatus.UNPROCESSABLE_CONTENT, message);
  }
}
