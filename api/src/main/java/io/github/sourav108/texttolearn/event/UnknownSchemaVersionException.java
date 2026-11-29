package io.github.sourav108.texttolearn.event;

/**
 * The envelope's {@code schemaVersion} is one this consumer does not support. Retrying cannot help
 * (the code must change first), so the record goes straight to the DLQ.
 */
public class UnknownSchemaVersionException extends InvalidEventException {

  private static final long serialVersionUID = 1L;

  public UnknownSchemaVersionException(String message) {
    super(message);
  }

  @Override
  public String errorClass() {
    return "UNKNOWN_SCHEMA_VERSION";
  }
}
