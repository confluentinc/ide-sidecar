package io.confluent.idesidecar.restapi.auth;

/**
 * A CCloud session check whose answer arrived after a sign-in or refresh replaced the token it
 * sent, so the answer says nothing about the session now.
 */
public class SessionCheckSupersededException extends RuntimeException {

  private static final long serialVersionUID = 1L;

  public SessionCheckSupersededException() {
    super("A sign-in or token refresh replaced the token this session check sent");
  }
}
