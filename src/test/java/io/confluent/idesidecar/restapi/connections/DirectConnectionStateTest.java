package io.confluent.idesidecar.restapi.connections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import io.confluent.idesidecar.restapi.clients.RetryAfterException;
import io.confluent.idesidecar.restapi.testutil.LogCapture;
import io.confluent.idesidecar.restapi.testutil.SchemaRegistryGiveUps;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import java.net.ConnectException;
import java.time.Duration;
import java.util.List;
import java.util.logging.Level;
import org.junit.jupiter.api.Test;

class DirectConnectionStateTest {

  private static final String URI = "http://localhost:8081";

  @Test
  void schemaRegistryErrorMessageShouldPassOnARequestToRetryLater() {
    var busy = new RetryAfterException(
        new RestClientException("Service Unavailable", 503, 50301),
        Duration.ofSeconds(120),
        "retries ran out"
    );

    var message = DirectConnectionState.schemaRegistryErrorMessage(busy, URI);

    assertEquals(
        "Schema Registry asked to retry after 2m, but retries ran out: Service Unavailable; "
            + "error code: 50301 (http://localhost:8081)",
        message
    );
  }

  @Test
  void schemaRegistryErrorMessageShouldSayUnreachableWhenTheConnectionFails() {
    var message = DirectConnectionState.schemaRegistryErrorMessage(
        new ConnectException("Connection refused"), URI
    );

    assertEquals("Unable to reach the Schema Registry URL http://localhost:8081", message);
  }

  @Test
  void schemaRegistryErrorMessageShouldLeaveTheUrlsSecretsOut() {
    var withSecrets = "https://key:se/cret@sr.example:8081/x?token=abc";

    var busy = DirectConnectionState.schemaRegistryErrorMessage(
        new RetryAfterException(
            new RestClientException("Too Many Requests", 429, 42901),
            Duration.ofSeconds(1),
            "retries ran out"
        ),
        withSecrets
    );
    var unreachable = DirectConnectionState.schemaRegistryErrorMessage(
        new ConnectException("Connection refused"), withSecrets
    );
    var other = DirectConnectionState.schemaRegistryErrorMessage(
        new IllegalStateException("bad " + withSecrets), withSecrets
    );

    for (var message : List.of(busy, unreachable, other)) {
      assertFalse(message.contains("se/cret") || message.contains("token"), message);
    }
    assertEquals("Unable to reach the Schema Registry URL https://sr.example:8081/x", unreachable);
  }

  @Test
  void aFailedStatusCheckShouldNotLogAGiveUpAtErrorAgain() throws Exception {
    var givenUp = SchemaRegistryGiveUps.loggedGiveUp();

    try (var logs = LogCapture.of(DirectConnectionState.class)) {
      DirectConnectionState.logSchemaRegistryStatusFailure(givenUp);

      assertEquals(List.of(), logs.messagesAtLeast(Level.SEVERE));
    }
  }

  @Test
  void aFailedStatusCheckShouldLogOtherFailuresAtError() {
    try (var logs = LogCapture.of(DirectConnectionState.class)) {
      DirectConnectionState.logSchemaRegistryStatusFailure(new IllegalStateException("broken"));

      assertEquals(1, logs.messagesAtLeast(Level.SEVERE).size());
    }
  }
}
