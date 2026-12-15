package io.confluent.idesidecar.restapi.exceptions;

/**
 * A produce request that didn't finish within its deadline, answered with 504 Gateway Timeout so
 * it doesn't read as a bad request or a server error.
 */
public class ProduceTimeoutException extends RuntimeException {

  private static final long serialVersionUID = 1L;

  public ProduceTimeoutException(String message, Throwable cause) {
    super(message, cause);
  }
}
