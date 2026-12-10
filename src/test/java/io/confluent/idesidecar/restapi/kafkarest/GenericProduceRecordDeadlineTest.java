package io.confluent.idesidecar.restapi.kafkarest;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.confluent.idesidecar.restapi.clients.KafkaProducerClients;
import io.confluent.idesidecar.restapi.clients.SchemaRegistryClient;
import io.confluent.idesidecar.restapi.clients.SchemaRegistryClients;
import io.confluent.idesidecar.restapi.clients.SidecarRestService;
import io.confluent.idesidecar.restapi.exceptions.ExceptionMappers;
import io.confluent.idesidecar.restapi.exceptions.ProduceTimeoutException;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.smallrye.mutiny.Uni;
import jakarta.ws.rs.BadRequestException;
import java.net.SocketTimeoutException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.errors.ThrottlingQuotaExceededException;
import org.junit.jupiter.api.Test;

class GenericProduceRecordDeadlineTest {

  private static final Duration TIMEOUT = Duration.ofSeconds(20);
  private static final ProduceRequestData DATA =
      new ProduceRequestData(null, null, null, null, 1, null, "data");
  private static final ProduceRequest REQUEST =
      new ProduceRequest(null, List.of(), DATA, DATA, null);

  /**
   * Counts the records it would send instead of sending them.
   */
  private static final class NotSending extends GenericProduceRecord {

    final AtomicInteger sent = new AtomicInteger();

    @Override
    protected Uni<ProduceContext> sendSerializedRecord(ProduceContext c) {
      sent.incrementAndGet();
      return Uni.createFrom().item(c);
    }
  }

  @Test
  void shouldLookUpAndSerializeWithSchemasUnderOneDeadline() {
    var deadlines = new CopyOnWriteArrayList<Optional<Instant>>();
    var producer = producer(TIMEOUT);
    when(producer.schemaManager.getSchema(any(), anyString(), any(), anyBoolean()))
        .thenAnswer(invocation -> {
          deadlines.add(SidecarRestService.currentDeadline());
          return Optional.empty();
        });
    when(producer.recordSerializer.serialize(any(), any(), anyString(), any(), anyBoolean()))
        .thenAnswer(invocation -> {
          deadlines.add(SidecarRestService.currentDeadline());
          return null;
        });
    var started = Instant.now();

    producer.produce("connection", "cluster", "topic", true, REQUEST)
        .await().atMost(Duration.ofSeconds(5));

    // Schema Registry's Retry-After waits would otherwise outlast the extension's 30s timeout
    assertFalse(deadlines.isEmpty());
    for (var deadline : deadlines) {
      assertTrue(deadline.isPresent(), "no deadline");
      assertFalse(deadline.get().isBefore(started.plus(TIMEOUT)), deadline.get().toString());
      assertFalse(deadline.get().isAfter(Instant.now().plus(TIMEOUT)), deadline.get().toString());
    }
  }

  @Test
  void shouldAnswerATimedOutLookupAsATimeout() {
    var producer = producer(TIMEOUT);
    when(producer.schemaManager.getSchema(any(), anyString(), any(), anyBoolean()))
        .thenThrow(new RuntimeException(deadlinePassed()));

    var failure = failureOf(producer, false);

    assertInstanceOf(ProduceTimeoutException.class, failure);
    assertEquals(0, producer.sent.get());
  }

  @Test
  void shouldAnswerAtTheDeadlineWhileGettingTheSchemaRegistryClient() {
    var producer = producer(Duration.ofMillis(300));
    when(producer.schemaRegistryClients.getClientByKafkaClusterId(anyString(), anyString()))
        .thenAnswer(invocation -> {
          Thread.sleep(3_000);
          return mock(SchemaRegistryClient.class);
        });
    var started = System.nanoTime();

    var failure = failureOf(producer, false);

    var elapsed = Duration.ofNanos(System.nanoTime() - started);
    assertInstanceOf(ProduceTimeoutException.class, failure);
    assertTrue(elapsed.toMillis() < 1_500, "took " + elapsed);
  }

  @Test
  void shouldAnswerAtTheDeadlineWhileGettingTheProducer() {
    var producer = new NativeProduceRecord();
    producer.produceSchemaTimeoutMs = 500;
    producer.topicManager = mock(TopicManager.class);
    when(producer.topicManager.getKafkaTopic(anyString(), anyString(), anyBoolean()))
        .thenReturn(Uni.createFrom().item(mock(TopicDescription.class)));
    producer.schemaRegistryClients = mock(SchemaRegistryClients.class);
    producer.schemaManager = mock(SchemaManager.class);
    when(producer.schemaManager.getSchema(any(), anyString(), any(), anyBoolean()))
        .thenReturn(Optional.empty());
    producer.recordSerializer = mock(RecordSerializer.class);
    producer.kafkaProducerClients = mock(KafkaProducerClients.class);
    when(producer.kafkaProducerClients.getClient(anyString(), anyString()))
        .thenAnswer(invocation -> {
          Thread.sleep(3_000);
          return null;
        });
    var started = System.nanoTime();

    var failure = assertThrows(
        ProduceTimeoutException.class,
        () -> producer.produce("connection", "cluster", "topic", false, REQUEST)
            .await().atMost(Duration.ofSeconds(5))
    );

    var elapsed = Duration.ofNanos(System.nanoTime() - started);
    assertTrue(elapsed.toMillis() < 1_500, "took " + elapsed + ": " + failure.getMessage());
  }

  @Test
  void shouldAnswerSchemaRegistrysOwnTimeoutDuringALookupAsATimeout() {
    var producer = producer(TIMEOUT);
    when(producer.schemaManager.getSchema(any(), anyString(), any(), anyBoolean()))
        .thenThrow(
            new RuntimeException(new RestClientException("Operation timed out", 500, 50002))
        );

    var failure = failureOf(producer, false);

    // the same answer as when serializing
    assertInstanceOf(ProduceTimeoutException.class, failure);
  }

  @Test
  void shouldAnswerAtTheDeadlineWhileALookupIsStillBlocked() {
    // the Schema Registry client looks schemas up under a lock another request can hold
    var producer = producer(Duration.ofMillis(300));
    when(producer.schemaManager.getSchema(any(), anyString(), any(), anyBoolean()))
        .thenAnswer(invocation -> {
          Thread.sleep(3_000);
          return Optional.empty();
        });
    var started = System.nanoTime();

    var failure = failureOf(producer, false);

    var elapsed = Duration.ofNanos(System.nanoTime() - started);
    assertInstanceOf(ProduceTimeoutException.class, failure);
    assertTrue(elapsed.toMillis() < 1_500, "took " + elapsed);
  }

  @Test
  void shouldAnswerATimedOutSerializationAsATimeoutRatherThanABadRequest() {
    var producer = producer(TIMEOUT);
    when(producer.schemaManager.getSchema(any(), anyString(), any(), anyBoolean()))
        .thenReturn(Optional.empty());
    when(producer.recordSerializer.serialize(any(), any(), anyString(), any(), anyBoolean()))
        .thenThrow(new RuntimeException("Failed to serialize key", deadlinePassed()));

    var failure = failureOf(producer, false);

    assertInstanceOf(ProduceTimeoutException.class, failure);
    assertEquals(0, producer.sent.get());
  }

  @Test
  void shouldKeepABadRequestWhenOnlyOneSideTimedOut() {
    var producer = producer(TIMEOUT);
    when(producer.schemaManager.getSchema(any(), anyString(), any(), anyBoolean()))
        .thenReturn(Optional.empty());
    when(producer.recordSerializer.serialize(any(), any(), anyString(), any(), eq(true)))
        .thenThrow(new BadRequestException("Failed to parse data: Expected int"));
    when(producer.recordSerializer.serialize(any(), any(), anyString(), any(), eq(false)))
        .thenThrow(new RuntimeException(deadlinePassed()));

    var failure = failureOf(producer, false);

    // the key needs fixing either way
    assertInstanceOf(BadRequestException.class, failure);
  }

  @Test
  void shouldKeepABadRequestWhenTheOtherSideTimedOutFirst() {
    var producer = producer(TIMEOUT);
    when(producer.schemaManager.getSchema(any(), anyString(), any(), anyBoolean()))
        .thenReturn(Optional.empty());
    when(producer.recordSerializer.serialize(any(), any(), anyString(), any(), eq(true)))
        .thenThrow(new RuntimeException(deadlinePassed()));
    when(producer.recordSerializer.serialize(any(), any(), anyString(), any(), eq(false)))
        .thenThrow(new BadRequestException("Failed to parse data: Expected int"));

    var failure = failureOf(producer, false);

    assertInstanceOf(BadRequestException.class, failure);
  }

  @Test
  void shouldAnswerASchemaRegistryServerErrorTheSerdeRewrapsAs500() {
    // the serde turns a 500, as well as a 408, 503 or 504, into Kafka's own timeout
    var producer = serializingFails(serverError("Internal Server Error", 50001));

    var failure = failureOf(producer, false);

    var serverError = assertInstanceOf(RestClientException.class, failure);
    assertEquals(500, serverError.getStatus());
    assertEquals(50001, serverError.getErrorCode());
  }

  @Test
  void shouldAnswerSchemaRegistrysOwnOperationTimeoutAsATimeout() {
    var producer = serializingFails(serverError("Operation timed out", 50002));

    var failure = failureOf(producer, false);

    assertInstanceOf(ProduceTimeoutException.class, failure);
  }

  @Test
  void shouldAnswerAServerErrorWhoseBodyWasCutOffAsATimeout() {
    var cutOff = new RestClientException("the rest didn't arrive in time", 500, 500);
    cutOff.addSuppressed(new SocketTimeoutException("cut off at the deadline"));
    var producer = serializingFails(new RuntimeException(
        "Failed to serialize value",
        new org.apache.kafka.common.errors.TimeoutException("cut off", cutOff)
    ));

    var failure = failureOf(producer, false);

    assertInstanceOf(ProduceTimeoutException.class, failure);
  }

  @Test
  void shouldLeaveTheQueryOutOfABadRequestsMessage() {
    var producer = serializingFails(
        new RuntimeException("Failed to serialize value: no schema at https://u:p@h/x?t=1")
    );

    var failure = failureOf(producer, false);

    var badRequest = assertInstanceOf(BadRequestException.class, failure);
    assertFalse(badRequest.getMessage().contains("t=1"), badRequest.getMessage());
    assertFalse(badRequest.getMessage().contains("u:p"), badRequest.getMessage());
  }

  @Test
  void shouldAnswerASchemaRegistryRateLimitTheSerdeRewrapsAs429() {
    var producer = producer(TIMEOUT);
    when(producer.schemaManager.getSchema(any(), anyString(), any(), anyBoolean()))
        .thenReturn(Optional.empty());
    // the serde turns a 429 into this, keeping its message but not its cause
    when(producer.recordSerializer.serialize(any(), any(), anyString(), any(), anyBoolean()))
        .thenThrow(new RuntimeException(
            "Failed to serialize value",
            new ThrottlingQuotaExceededException(
                "Schema Registry asked to retry after 60s, but retries ran out: Too Many Requests;"
                    + " error code: 42901"
            )
        ));

    var failure = failureOf(producer, false);

    var tooManyRequests = assertInstanceOf(RestClientException.class, failure);
    assertEquals(429, tooManyRequests.getStatus());
    assertEquals(42901, tooManyRequests.getErrorCode());
    assertEquals(
        "Schema Registry rate-limited producing to topic topic: Schema Registry asked to retry"
            + " after 60s, but retries ran out: Too Many Requests; error code: 42901",
        tooManyRequests.getMessage()
    );
  }

  @Test
  void shouldAnswerASchemaRegistryTimeoutTheSerdeRewrapsAsATimeout() {
    var producer = producer(TIMEOUT);
    when(producer.schemaManager.getSchema(any(), anyString(), any(), anyBoolean()))
        .thenReturn(Optional.empty());
    // the serde turns a 5xx it gave up on into Kafka's own timeout
    when(producer.recordSerializer.serialize(any(), any(), anyString(), any(), anyBoolean()))
        .thenThrow(new RuntimeException(
            "Failed to serialize value",
            new org.apache.kafka.common.errors.TimeoutException(
                "Service Unavailable", new RestClientException("Service Unavailable", 503, 50301)
            )
        ));

    var failure = failureOf(producer, false);

    assertInstanceOf(ProduceTimeoutException.class, failure);
  }

  @Test
  void shouldNotBlameTheWholeTimeoutForAReadThatTimedOutEarly() {
    var producer = producer(TIMEOUT);
    when(producer.schemaManager.getSchema(any(), anyString(), any(), anyBoolean()))
        .thenThrow(new RuntimeException(new SocketTimeoutException("Read timed out")));

    var failure = failureOf(producer, false);

    assertInstanceOf(ProduceTimeoutException.class, failure);
    assertFalse(failure.getMessage().contains("within"), failure.getMessage());
  }

  @Test
  void shouldNotSendOnceTheDeadlineHasPassed() {
    var producer = producer(Duration.ofMillis(100));
    when(producer.schemaManager.getSchema(any(), anyString(), any(), anyBoolean()))
        .thenAnswer(invocation -> {
          // the lookups end just past the deadline without noticing it
          Thread.sleep(200);
          return Optional.empty();
        });

    var failure = failureOf(producer, false);

    assertInstanceOf(ProduceTimeoutException.class, failure);
    assertEquals(0, producer.sent.get());
  }

  @Test
  void shouldEndATopicCheckThatOutlastsTheDeadline() {
    var producer = new NativeProduceRecord();
    producer.produceSchemaTimeoutMs = 200;
    producer.topicManager = mock(TopicManager.class);
    when(producer.topicManager.getKafkaTopic(anyString(), anyString(), anyBoolean()))
        .thenReturn(Uni.createFrom().nothing());
    var started = System.nanoTime();

    var failure = assertThrows(
        ProduceTimeoutException.class,
        () -> producer.produce("connection", "cluster", "topic", false, REQUEST)
            .await().atMost(Duration.ofSeconds(5))
    );

    var elapsed = Duration.ofNanos(System.nanoTime() - started);
    assertTrue(elapsed.toMillis() < 2_000, "took " + elapsed);
    assertTrue(failure.getMessage().contains("topic"), failure.getMessage());
  }

  @Test
  void shouldAnswerKafkasOwnTopicCheckTimeoutAsATimeout() {
    var producer = new NativeProduceRecord();
    producer.produceSchemaTimeoutMs = TIMEOUT.toMillis();
    producer.topicManager = mock(TopicManager.class);
    when(producer.topicManager.getKafkaTopic(anyString(), anyString(), anyBoolean()))
        .thenReturn(Uni.createFrom().failure(
            new org.apache.kafka.common.errors.TimeoutException("Timed out waiting for a node")
        ));

    // the same 504 as the produce deadline, not Kafka's 408
    assertThrows(
        ProduceTimeoutException.class,
        () -> producer.produce("connection", "cluster", "topic", false, REQUEST)
            .await().atMost(Duration.ofSeconds(5))
    );
  }

  @Test
  void shouldKeepTheRateLimitsErrorCodeWhenItsMessageEndsInAUrl() {
    var producer = serializingFails(new RuntimeException(
        "Failed to serialize value",
        new ThrottlingQuotaExceededException(
            "Too Many Requests, see https://docs.example/rl#limits; error code: 42901"
        )
    ));

    var failure = failureOf(producer, false);

    var tooManyRequests = assertInstanceOf(RestClientException.class, failure);
    assertEquals(42901, tooManyRequests.getErrorCode());
    assertEquals(
        "Schema Registry rate-limited producing to topic topic: Too Many Requests, see"
            + " https://docs.example/rl#<redacted>; error code: 42901",
        tooManyRequests.getMessage()
    );
  }

  @Test
  void aSchemaRegistryErrorShouldAnswerWithoutTheUrlSecretsItQuotes() {
    // a gateway's non-JSON body lands in the message verbatim
    var response = new ExceptionMappers().mapRestClientException(new RestClientException(
        "Unable to parse error message from schema registry: '(GET https://u:p@h/x?token=t)'",
        404, 40403
    ));

    var body = response.getEntity().toString();
    assertFalse(body.contains("token=t"), body);
    assertFalse(body.contains("u:p"), body);
  }

  @Test
  void aProduceTimeoutShouldAnswer504() {
    var response = new ExceptionMappers().mapProduceTimeoutException(
        new ProduceTimeoutException("Producing to topic t didn't finish within 20s", null)
    );

    assertEquals(504, response.getStatus());
  }

  private static NotSending producer(Duration timeout) {
    var producer = new NotSending();
    producer.produceSchemaTimeoutMs = timeout.toMillis();
    producer.schemaRegistryClients = mock(SchemaRegistryClients.class);
    when(producer.schemaRegistryClients.getClientByKafkaClusterId(anyString(), anyString()))
        .thenReturn(mock(SchemaRegistryClient.class));
    producer.schemaManager = mock(SchemaManager.class);
    producer.recordSerializer = mock(RecordSerializer.class);
    return producer;
  }

  private static NotSending serializingFails(RuntimeException failure) {
    var producer = producer(TIMEOUT);
    when(producer.schemaManager.getSchema(any(), anyString(), any(), anyBoolean()))
        .thenReturn(Optional.empty());
    when(producer.recordSerializer.serialize(any(), any(), anyString(), any(), anyBoolean()))
        .thenThrow(failure);
    return producer;
  }

  private static RuntimeException serverError(String message, int errorCode) {
    return new RuntimeException(
        "Failed to serialize value",
        new org.apache.kafka.common.errors.TimeoutException(
            message, new RestClientException(message, 500, errorCode)
        )
    );
  }

  private static Throwable failureOf(NotSending producer, boolean dryRun) {
    return producer.produce("connection", "cluster", "topic", dryRun, REQUEST)
        .map(response -> (Throwable) new AssertionError("expected a failure"))
        .onFailure().recoverWithItem(failure -> failure)
        .await().atMost(Duration.ofSeconds(5));
  }

  private static SocketTimeoutException deadlinePassed() {
    return new SocketTimeoutException(
        "The deadline for Schema Registry request /subjects/topic-value/versions/1 has passed"
    );
  }
}
