package io.confluent.idesidecar.restapi.kafkarest;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.confluent.idesidecar.restapi.clients.SchemaRegistryClient;
import io.confluent.idesidecar.restapi.clients.SchemaRegistryClients;
import io.confluent.idesidecar.restapi.clients.SidecarRestService;
import io.smallrye.mutiny.Uni;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;

class GenericProduceRecordDeadlineTest {

  private static final Duration TIMEOUT = Duration.ofSeconds(20);

  /**
   * Hands back the serialized record instead of sending it.
   */
  private static final class NotSending extends GenericProduceRecord {

    @Override
    protected Uni<ProduceContext> sendSerializedRecord(ProduceContext c) {
      return Uni.createFrom().item(c);
    }
  }

  @Test
  void shouldLookUpAndSerializeWithSchemasUnderOneDeadline() {
    var deadlines = new CopyOnWriteArrayList<Optional<Instant>>();
    var producer = new NotSending();
    producer.produceSchemaTimeoutMs = TIMEOUT.toMillis();
    producer.schemaRegistryClients = mock(SchemaRegistryClients.class);
    when(producer.schemaRegistryClients.getClientByKafkaClusterId(anyString(), anyString()))
        .thenReturn(mock(SchemaRegistryClient.class));
    producer.schemaManager = mock(SchemaManager.class);
    when(producer.schemaManager.getSchema(any(), anyString(), any(), anyBoolean()))
        .thenAnswer(invocation -> {
          deadlines.add(SidecarRestService.currentDeadline());
          return Optional.empty();
        });
    producer.recordSerializer = mock(RecordSerializer.class);
    when(producer.recordSerializer.serialize(any(), any(), anyString(), any(), anyBoolean()))
        .thenAnswer(invocation -> {
          deadlines.add(SidecarRestService.currentDeadline());
          return null;
        });
    var data = new ProduceRequestData(null, null, null, null, 1, null, "data");
    var request = new ProduceRequest(null, List.of(), data, data, null);
    var started = Instant.now();

    producer.produce("connection", "cluster", "topic", true, request)
        .await().atMost(Duration.ofSeconds(5));

    // Schema Registry's Retry-After waits would otherwise outlast the extension's 30s timeout
    assertFalse(deadlines.isEmpty());
    for (var deadline : deadlines) {
      assertTrue(deadline.isPresent(), "no deadline");
      assertFalse(deadline.get().isBefore(started.plus(TIMEOUT)), deadline.get().toString());
      assertFalse(deadline.get().isAfter(Instant.now().plus(TIMEOUT)), deadline.get().toString());
    }
  }
}
