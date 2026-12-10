package io.confluent.idesidecar.restapi.kafkarest;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.confluent.idesidecar.restapi.clients.ClientConfigurator;
import io.confluent.idesidecar.restapi.testutil.LogCapture;
import io.confluent.idesidecar.restapi.testutil.SchemaRegistryGiveUps;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import java.net.SocketTimeoutException;
import java.util.List;
import java.util.Optional;
import java.util.logging.Level;
import org.junit.jupiter.api.Test;

class RecordSerializerTimeoutTest {

  @Test
  void shouldPassATimeoutOnWithoutLoggingItAtError() {
    var serializer = new RecordSerializer();
    serializer.clientConfigurator = mock(ClientConfigurator.class);
    var timeout = new SocketTimeoutException("The deadline for Schema Registry request has passed");
    when(serializer.clientConfigurator.getSerdeConfigs(any(), anyBoolean()))
        .thenThrow(new RuntimeException(timeout));

    try (var logs = LogCapture.of(RecordSerializer.class)) {
      var thrown = assertThrows(
          RuntimeException.class,
          () -> serializer.serialize(
              mock(SchemaRegistryClient.class), Optional.empty(), "topic", "data", false
          )
      );

      // the deadline's give-up is already logged at ERROR, and the producer answers a timeout
      assertTrue(GenericProduceRecord.isTimeout(thrown), thrown.toString());
      assertEquals(List.of(), logs.messagesAtLeast(Level.SEVERE));
    }
  }

  @Test
  void shouldNotLogAGiveUpTheSchemaRegistryClientLoggedAtErrorAgain() throws Exception {
    var serializer = new RecordSerializer();
    serializer.clientConfigurator = mock(ClientConfigurator.class);
    when(serializer.clientConfigurator.getSerdeConfigs(any(), anyBoolean()))
        .thenThrow(new RuntimeException(SchemaRegistryGiveUps.loggedGiveUp()));

    try (var logs = LogCapture.of(RecordSerializer.class)) {
      assertThrows(
          RuntimeException.class,
          () -> serializer.serialize(
              mock(SchemaRegistryClient.class), Optional.empty(), "topic", "data", false
          )
      );

      assertEquals(List.of(), logs.messagesAtLeast(Level.SEVERE));
    }
  }
}
