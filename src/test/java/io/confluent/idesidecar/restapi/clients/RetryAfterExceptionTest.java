package io.confluent.idesidecar.restapi.clients;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import java.time.Duration;
import org.junit.jupiter.api.Test;

class RetryAfterExceptionTest {

  @Test
  void shouldLeaveTheUrlSecretsTheServerQuotesOut() {
    // the proxy and the message viewer show this message as is
    var serverError =
        new RestClientException("Too Many Requests for https://u:p@h/x?token=t", 429, 42901);

    var retryAfter = new RetryAfterException(serverError, Duration.ofSeconds(1), "retries ran out");

    assertFalse(retryAfter.getMessage().contains("token=t"), retryAfter.getMessage());
    assertFalse(retryAfter.getMessage().contains("u:p"), retryAfter.getMessage());
    assertEquals(42901, retryAfter.getErrorCode());
  }
}
