package io.confluent.idesidecar.restapi.kafkarest;

import static io.confluent.idesidecar.restapi.util.ExceptionUtil.unwrapWithCombinedMessage;
import static io.confluent.idesidecar.restapi.util.MutinyUtil.uniItem;

import io.confluent.idesidecar.restapi.clients.KafkaProducerClients;
import io.confluent.idesidecar.restapi.clients.SchemaRegistryClients;
import io.confluent.idesidecar.restapi.clients.SidecarRestService;
import io.confluent.idesidecar.restapi.clients.SidecarRestService.SchemaRegistryCall;
import io.confluent.idesidecar.restapi.exceptions.ProduceTimeoutException;
import io.confluent.idesidecar.restapi.kafkarest.model.ProduceResponse;
import io.confluent.idesidecar.restapi.kafkarest.model.ProduceResponseData;
import io.confluent.idesidecar.restapi.util.ExceptionUtil;
import io.confluent.idesidecar.restapi.util.MutinyUtil;
import io.confluent.idesidecar.restapi.util.TimeUtil;
import io.confluent.idesidecar.restapi.util.UriUtil;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.confluent.kafka.serializers.KafkaJsonSerializer;
import io.quarkus.logging.Log;
import io.smallrye.mutiny.CompositeException;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.infrastructure.Infrastructure;
import jakarta.inject.Inject;
import jakarta.ws.rs.BadRequestException;
import java.io.IOException;
import java.net.SocketTimeoutException;
import java.time.Duration;
import java.time.Instant;
import java.util.Date;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.eclipse.microprofile.config.inject.ConfigProperty;

public abstract class GenericProduceRecord {

  /**
   * How long one produce request may take before it's sent: checking the topic, looking up its
   * schemas, retries included, and serializing. Under the extension's 30s request timeout, so the
   * request gives up before the extension does. A send that has started runs to the producer's
   * own timeouts.
   */
  @ConfigProperty(name = "ide-sidecar.produce-schema-timeout-ms")
  long produceSchemaTimeoutMs;

  @Inject
  SchemaRegistryClients schemaRegistryClients;

  @Inject
  KafkaProducerClients kafkaProducerClients;

  @Inject
  RecordSerializer recordSerializer;
  @Inject
  SchemaManager schemaManager;

  @Inject
  PartitionManager partitionManager;

  @Inject
  TopicManager topicManager;

  public Uni<ProduceResponse> produce(
      String connectionId,
      String clusterId,
      String topicName,
      boolean dryRun,
      ProduceRequest produceRequest
  ) {
    return produce(newContext(connectionId, clusterId, topicName, produceRequest), dryRun);
  }

  /**
   * The context for a request arriving now, with its deadline.
   */
  protected ProduceContext newContext(
      String connectionId,
      String clusterId,
      String topicName,
      ProduceRequest produceRequest
  ) {
    return ProduceContext.fromRequest(
        connectionId,
        clusterId,
        topicName,
        produceRequest,
        Instant.now().plusMillis(produceSchemaTimeoutMs)
    );
  }

  public Uni<ProduceResponse> produce(ProduceContext produceContext, boolean dryRun) {
    var uptoDryRun = uniItem(produceContext)
        .chain(this::ensureKeyOrValueDataExists)
        .chain(this::fetchSchemaRegistryClient)
        .chain(this::getSchemas)
        .chain(this::serialize)
        .onFailure(RuntimeException.class)
        .transform(this::lookForRestClientException);

    if (dryRun) {
      return answeringTimeouts(produceContext, uptoDryRun
          // Return a 200 response with the cluster and topic name set.
          // This should indicate that the request as a whole is valid.
          .map(c -> ProduceResponse
              .builder()
              .clusterId(c.clusterId())
              .topicName(c.topicName())
              .build()
          ));
    } else {
      return answeringTimeouts(produceContext, uptoDryRun
          .chain(c -> beforeDeadline(c, "sending the record"))
          .chain(this::sendSerializedRecord)
          .onFailure(RuntimeException.class)
          .transform(this::lookForRestClientException)
          .map(this::toProduceResponse));
    }
  }

  /**
   * {@code step}, failing with a timeout if it hasn't finished by {@code c}'s deadline.
   */
  protected static <T> Uni<T> withinDeadline(ProduceContext c, String step, Uni<T> uni) {
    return Uni.createFrom().deferred(() -> {
      var left = Duration.between(Instant.now(), c.deadline());
      if (!left.isPositive()) {
        return Uni.createFrom().failure(new TimeoutException("The deadline passed before " + step));
      }
      return uni
          .ifNoItem().after(left)
          .failWith(() -> new TimeoutException("The deadline passed while " + step));
    });
  }

  /**
   * {@code c}, unless its deadline has passed before {@code step} starts.
   */
  protected static Uni<ProduceContext> beforeDeadline(ProduceContext c, String step) {
    return Instant.now().isBefore(c.deadline())
        ? Uni.createFrom().item(c)
        : Uni.createFrom().failure(new TimeoutException("The deadline passed before " + step));
  }

  /**
   * {@code uni}, with any timeout answered as a {@link ProduceTimeoutException}.
   */
  protected <T> Uni<T> answeringTimeouts(ProduceContext c, Uni<T> uni) {
    return uni.onFailure(GenericProduceRecord::isTimeout).transform(f -> timedOut(c, f));
  }

  /**
   * The {@link ProduceTimeoutException} for {@code failure}, logged once: at DEBUG when
   * {@link SidecarRestService} already logged giving up on it at ERROR.
   */
  private Throwable timedOut(ProduceContext c, Throwable failure) {
    if (failure instanceof ProduceTimeoutException) {
      return failure;
    }
    var message = "Producing to topic %s didn't finish within %s: %s".formatted(
        c.topicName(),
        TimeUtil.humanReadableDuration(Duration.ofMillis(produceSchemaTimeoutMs)),
        UriUtil.redactUrls(ExceptionUtil.unwrap(failure).getMessage())
    );
    if (SidecarRestService.loggedGivingUp(failure)) {
      Log.debug(message, failure);
    } else {
      Log.error(message, failure);
    }
    return new ProduceTimeoutException(message, failure);
  }

  private Throwable lookForRestClientException(Throwable throwable) {
    if (throwable.getCause() instanceof RestClientException) {
      return throwable.getCause();
    }

    return throwable;
  }


  /**
   * Ensure that either key or value data is provided in the request. If neither is provided, throw
   * a 400.
   *
   * @param c The context object.
   * @return A Uni that emits the context object if key or value data is provided.
   */
  private Uni<ProduceContext> ensureKeyOrValueDataExists(ProduceContext c) {
    if (c.produceRequest().key().data() == null
        && c.produceRequest().value().data() == null) {
      return Uni.createFrom().failure(
          new BadRequestException("Key and value data cannot both be null")
      );
    }
    return MutinyUtil.uniItem(c);
  }

  /**
   * Fetch the Schema Registry and Kafka Producer clients for the given cluster.
   *
   * @param c The context object.
   * @return A Uni that emits the context object with the clients set.
   */
  private Uni<ProduceContext> fetchSchemaRegistryClient(ProduceContext c) {
    return uniItem(
        () -> schemaRegistryClients.getClientByKafkaClusterId(c.connectionId(), c.clusterId())
    )
        .runSubscriptionOn(Infrastructure.getDefaultWorkerPool())
        .map(client -> c
            .with()
            .srClient(client)
            .build()
        );
  }

  /**
   * Use {@link SchemaManager#getSchema} to fetch schema information that may be provided for the
   * key and/or value data.
   *
   * @param c The context object.
   * @return A Uni that emits the context object with key/value schema set (can be empty).
   */
  private Uni<ProduceContext> getSchemas(ProduceContext c) {
    var deadline = c.deadline();
    return MutinyUtil.combineUnis(
            () -> byDeadline(deadline, () -> schemaManager.getSchema(
                c.srClient(),
                c.topicName(),
                c.produceRequest().key(),
                true
            )),
            () -> byDeadline(deadline, () -> schemaManager.getSchema(
                c.srClient(),
                c.topicName(),
                c.produceRequest().value(),
                false
            ))
        )
        .asTuple()
        // The SchemaRegistryClient uses java.net.HttpURLConnection under the hood
        // which is a synchronous I/O blocking client, so we run this on a worker pool of threads.
        .runSubscriptionOn(Infrastructure.getDefaultWorkerPool())
        .map(tuple -> c
            .with()
            .keySchema(tuple.getItem1())
            .valueSchema(tuple.getItem2())
            .build()
        );
  }

  /**
   * Use the {@link RecordSerializer#serialize} to serialize the key and value data based on
   * optionally provided schema information. If the computed schema is null, we use the
   * {@link KafkaJsonSerializer} to serialize the data.
   *
   * @param c The context object.
   * @return A Uni that emits the context object with the serialized key and value set.
   */
  private Uni<ProduceContext> serialize(ProduceContext c) {
    var deadline = c.deadline();
    return MutinyUtil.combineUnis(
            () -> byDeadline(deadline, () -> recordSerializer.serialize(
                c.srClient(),
                c.keySchema(),
                c.topicName(),
                c.produceRequest().key().data(),
                true
            )),
            () -> byDeadline(deadline, () -> recordSerializer.serialize(
                c.srClient(),
                c.valueSchema(),
                c.topicName(),
                c.produceRequest().value().data(),
                false
            )))
        // If several failures have been collected,
        // a CompositeException is fired wrapping the different failures.
        .collectFailures()
        .with((key, value) -> c
            .with()
            .serializedKey(key)
            .serializedValue(value)
            .build()
        )
        .onFailure()
        .recoverWithUni(t -> {
          if (isTimeout(t)) {
            // not a bad request: answered as a timeout
            return Uni.createFrom().failure(t);
          }
          if (t instanceof CompositeException e) {
            return Uni.createFrom().failure(new BadRequestException(
                "Failed to serialize both key and value: %s".formatted(
                    e
                        .getCauses()
                        .stream()
                        .map(ExceptionUtil::unwrapWithCombinedMessage)
                        .map(Throwable::getMessage)
                        .collect(Collectors.joining(", "))
                ), e)
            );
          } else {
            var rootCause = unwrapWithCombinedMessage(t);
            return Uni.createFrom().failure(
                new BadRequestException(rootCause.getMessage(), rootCause)
            );
          }
        });
  }

  protected abstract Uni<ProduceContext> sendSerializedRecord(ProduceContext c);

  /**
   * Whether {@code failure}, or anything it wraps, is a timeout: a deadline that passed or a read
   * that timed out.
   */
  static boolean isTimeout(Throwable failure) {
    if (failure instanceof CompositeException composite) {
      return composite.getCauses().stream().anyMatch(GenericProduceRecord::isTimeout);
    }
    for (int depth = 0; failure != null && depth < 32; failure = failure.getCause(), depth++) {
      if (failure instanceof SocketTimeoutException || failure instanceof TimeoutException) {
        return true;
      }
    }
    return false;
  }

  /**
   * Run {@code call} on this thread so that its Schema Registry requests, and the waits between
   * their retries, end by {@code deadline}.
   */
  private static <T> T byDeadline(Instant deadline, SchemaRegistryCall<T> call) {
    try {
      return SidecarRestService.withDeadline(deadline, call);
    } catch (IOException | RestClientException e) {
      // as the Schema Registry client itself does, for lookForRestClientException to unwrap
      throw new RuntimeException(e);
    }
  }

  protected Set<Header> getRecordHeaders(ProduceRequest produceRequest) {
    return produceRequest
        .headers()
        .stream()
        .map(h -> new RecordHeader(h.getName(), h.getValue()))
        .collect(Collectors.toUnmodifiableSet());
  }

  private ProduceResponse toProduceResponse(ProduceContext c) {
    return ProduceResponse
        .builder()
        .clusterId(c.clusterId())
        .topicName(c.topicName())
        .partitionId(c.recordMetadata().partition())
        .offset(c.recordMetadata().offset())
        .timestamp(new Date(c.recordMetadata().timestamp()))
        .key(toProduceResponseData(c.keySchema(), c.recordMetadata(), true))
        .value(toProduceResponseData(c.valueSchema(), c.recordMetadata(), false))
        .build();
  }

  private ProduceResponseData toProduceResponseData(
      Optional<SchemaManager.RegisteredSchema> schema,
      RecordMetadata metadata,
      boolean isKey
  ) {
    return ProduceResponseData
        .builder()
        .size((long) (isKey ? metadata.serializedKeySize() : metadata.serializedValueSize()))
        .schemaId(schema.map(SchemaManager.RegisteredSchema::schemaId).orElse(null))
        .subject(schema.map(SchemaManager.RegisteredSchema::subject).orElse(null))
        .schemaVersion(schema.map(SchemaManager.RegisteredSchema::schemaVersion).orElse(null))
        .type(schema.map(s -> s.parsedSchema().schemaType()).orElse(null))
        .build();
  }
}
