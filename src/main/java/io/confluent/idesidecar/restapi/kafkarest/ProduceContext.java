package io.confluent.idesidecar.restapi.kafkarest;

import com.google.protobuf.ByteString;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.soabase.recordbuilder.core.RecordBuilder;
import java.time.Instant;
import java.util.Optional;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.RecordMetadata;

/**
 * Context object for the produce record operation. This object is used to pass around the various
 * request parameters, clients, and computed fields from intermediate steps.
 */
@RecordBuilder
public record ProduceContext(
    String connectionId,
    String clusterId,
    String topicName,
    ProduceRequest produceRequest,
    // Fetched
    KafkaProducer<byte[], byte[]> producer,
    SchemaRegistryClient srClient,
    // Computed fields
    Optional<SchemaManager.RegisteredSchema> keySchema,
    Optional<SchemaManager.RegisteredSchema> valueSchema,
    ByteString serializedKey,
    ByteString serializedValue,
    RecordMetadata recordMetadata,
    // when the whole request must be done
    Instant deadline
) implements ProduceContextBuilder.With {

  public static ProduceContext fromRequest(
      String connectionId,
      String clusterId,
      String topicName,
      ProduceRequest produceRequest,
      Instant deadline
  ) {
    return ProduceContextBuilder.ProduceContext(
        connectionId,
        clusterId,
        topicName,
        produceRequest,
        null,
        null,
        Optional.empty(),
        Optional.empty(),
        null,
        null,
        null,
        deadline
    );
  }
}
