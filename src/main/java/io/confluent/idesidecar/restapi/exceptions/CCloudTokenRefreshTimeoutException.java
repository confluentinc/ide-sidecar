package io.confluent.idesidecar.restapi.exceptions;

/**
 * A CCloud token refresh, such as the one that checks a new organization ID, didn't finish in
 * time. CCloud was slow, so the request may work if tried again.
 */
public class CCloudTokenRefreshTimeoutException extends RuntimeException {

  public CCloudTokenRefreshTimeoutException(Throwable cause) {
    super(
        "Confluent Cloud didn't finish the token refresh in time; try again. "
            + cause.getMessage(),
        cause
    );
  }
}
