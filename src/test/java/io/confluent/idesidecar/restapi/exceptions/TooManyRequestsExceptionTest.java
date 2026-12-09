package io.confluent.idesidecar.restapi.exceptions;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class TooManyRequestsExceptionTest {

  @Test
  void shouldIncludeUrlAndRetryAfterInMessage() {
    var ex = new TooManyRequestsException(
        "https://api.confluent.cloud/api/org/v2/environments", 5);

    assertTrue(ex.getMessage().contains("environments"));
    assertTrue(ex.getMessage().contains("5s"));
    assertEquals(5, ex.getRetryAfterSeconds());
  }

  @Test
  void shouldLeaveTheQueryStringOutOfTheMessage() {
    var ex = new TooManyRequestsException(
        "https://api.confluent.cloud/api/org/v2/environments?page_token=abc", 5);

    assertEquals(
        "Too Many Requests (HTTP 429) from https://api.confluent.cloud/api/org/v2/environments"
            + " (retry-after: 5s)",
        ex.getMessage()
    );
  }

  @Test
  void shouldDefaultRetryAfterToNegativeOne() {
    var ex = new TooManyRequestsException("https://api.confluent.cloud/api/org/v2/environments");

    assertEquals(-1, ex.getRetryAfterSeconds());
    assertEquals(
        "Too Many Requests (HTTP 429) from https://api.confluent.cloud/api/org/v2/environments",
        ex.getMessage()
    );
  }

  @Test
  void shouldBeRuntimeException() {
    var ex = new TooManyRequestsException("https://example.com");

    assertTrue(ex instanceof RuntimeException);
  }
}
