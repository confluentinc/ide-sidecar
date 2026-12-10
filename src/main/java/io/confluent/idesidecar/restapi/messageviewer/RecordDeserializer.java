package io.confluent.idesidecar.restapi.messageviewer;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.net.UnknownServiceException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import io.netty.handler.codec.http.HttpResponseStatus;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.io.EncoderFactory;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.errors.ThrottlingQuotaExceededException;
import org.eclipse.microprofile.config.inject.ConfigProperty;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.NullNode;
import com.fasterxml.jackson.databind.node.TextNode;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.util.JsonFormat;

import graphql.VisibleForTesting;
import io.confluent.idesidecar.restapi.clients.RetryAfterException;
import io.confluent.idesidecar.restapi.clients.SchemaErrors;
import io.confluent.idesidecar.restapi.clients.SidecarRestService;
import io.confluent.idesidecar.restapi.kafkarest.SchemaFormat;
import io.confluent.idesidecar.restapi.messageviewer.data.SimpleConsumeMultiPartitionRequest;
import io.confluent.idesidecar.restapi.messageviewer.data.SimpleConsumeMultiPartitionResponse;
import io.confluent.idesidecar.restapi.models.DataFormat;
import io.confluent.idesidecar.restapi.models.KeyOrValueMetadata;
import io.confluent.idesidecar.restapi.proxy.KafkaRestProxyContext;
import io.confluent.idesidecar.restapi.util.ByteArrayJsonUtil;
import io.confluent.idesidecar.restapi.util.ConfigUtil;
import static io.confluent.idesidecar.restapi.util.ExceptionUtil.unwrap;
import io.confluent.idesidecar.restapi.util.ObjectMapperFactory;
import io.confluent.idesidecar.restapi.util.TimeUtil;
import io.confluent.idesidecar.restapi.util.UriUtil;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaDeserializer;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufDeserializer;
import io.quarkus.logging.Log;
import io.smallrye.mutiny.infrastructure.Infrastructure;
import io.soabase.recordbuilder.core.RecordBuilder;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;

import static io.confluent.kafka.serializers.schema.id.SchemaId.KEY_SCHEMA_ID_HEADER;
import static io.confluent.kafka.serializers.schema.id.SchemaId.MAGIC_BYTE_V0;
import static io.confluent.kafka.serializers.schema.id.SchemaId.MAGIC_BYTE_V1;
import static io.confluent.kafka.serializers.schema.id.SchemaId.VALUE_SCHEMA_ID_HEADER;

/**
 * Utility class for decoding record keys and values.
 */
@SuppressWarnings("checkstyle:ClassDataAbstractionCoupling")
@ApplicationScoped
public class RecordDeserializer {

  private static final Map<String, String> SERDE_CONFIGS = ConfigUtil
      .asMap("ide-sidecar.serde-configs");
  private static final ObjectMapper OBJECT_MAPPER = ObjectMapperFactory.getObjectMapper();
  private static final Duration CACHE_FAILED_SCHEMA_ID_FETCH_DURATION = Duration.ofSeconds(30);

  private final SchemaErrors schemaErrors;
  private final Duration schemaFetchTimeout;

  @Inject
  public RecordDeserializer(
      @ConfigProperty(name = "ide-sidecar.schema-fetch-timeout-ms")
      long schemaFetchTimeoutMs,
      SchemaErrors schemaErrors
  ) {
    this.schemaFetchTimeout = Duration.ofMillis(schemaFetchTimeoutMs);
    this.schemaErrors = schemaErrors;
  }

  @RecordBuilder
  public record DecodedResult(
      JsonNode value,
      String errorMessage,
      KeyOrValueMetadata metadata
  ) implements RecordDeserializerDecodedResultBuilder.With {

    /**
     * Creates a new DecodedResult with the given value and error message, for when there are no
     * schema details.
     *
     * @param value        The decoded value
     * @param errorMessage The error message, null if there is no error
     */
    public DecodedResult(JsonNode value, String errorMessage) {
      this(value, errorMessage, null);
    }
  }

  /**
   * Extracts the schema GUID from the Kafka record headers. We assume the raw bytes of the header
   * value starts with the magic byte (0x1) and has a length of at least 17 bytes.
   *
   * @param headers The Kafka record headers.
   * @param isKey   Whether the data is a key or value.
   * @return An Optional containing the schema GUID if present, or empty otherwise.
   */
  @VisibleForTesting
  public static Optional<UUID> getSchemaGuidFromHeaders(Headers headers, boolean isKey) {
    if (headers == null) {
      return Optional.empty();
    }
    var headerName = isKey ? KEY_SCHEMA_ID_HEADER : VALUE_SCHEMA_ID_HEADER;
    var header = headers.lastHeader(headerName);
    // The header value must hold at least 17 bytes: The leading magic byte and the 16-byte GUID.
    if (header == null || header.value() == null || header.value().length < 17) {
      return Optional.empty();
    }

    var buffer = ByteBuffer.wrap(header.value());
    var idVersion = buffer.get();
    // Check if the first byte matches the expected magic byte for GUID version
    if (idVersion != MAGIC_BYTE_V1) {
      return Optional.empty();
    }
    // Extract the GUID from the rest of the byte array
    var msb = buffer.getLong();
    var lsb = buffer.getLong();

    return Optional.of(new UUID(msb, lsb));
  }

  /**
   * Extracts the schema ID from the raw bytes if they are Schema Registry encoded. We assume the
   * raw bytes are Schema Registry encoded if they start with the magic byte (0x0) and have a length
   * of at least 5 bytes.
   *
   * @param rawBytes The raw bytes potentially containing the schema ID.
   * @return An Optional containing the schema ID if the bytes start with the magic byte,
   *         or empty if the bytes are null, too short, or don't start with the magic byte.
   */
  @VisibleForTesting
  static Optional<Integer> getSchemaIdFromRawBytes(byte[] rawBytes) {
    if (rawBytes == null || rawBytes.length < 5 || rawBytes[0] != MAGIC_BYTE_V0) {
      return Optional.empty();
    }
    var buffer = ByteBuffer.wrap(rawBytes, 1, 4);
    return Optional.of(buffer.getInt());
  }

  /**
   * Handles deserialization of Avro-encoded bytes.
   *
   * @param bytes     The Avro-encoded bytes to deserialize.
   * @param topicName topicName.
   * @param sr        The SchemaRegistryClient used for deserialization.
   * @param isKey     Whether the bytes are a key or value.
   * @param headers   The Kafka record headers (may contain schema ID).
   * @return The deserialized JsonNode.
   */
  private JsonNode handleAvro(
      byte[] bytes, String topicName, SchemaRegistryClient sr, boolean isKey, Headers headers
  ) {
    try (
        var outputStream = new ByteArrayOutputStream();
        var avroDeserializer = new KafkaAvroDeserializer(sr)
    ) {
      avroDeserializer.configure(SERDE_CONFIGS, isKey);
      var genericObject = avroDeserializer.deserialize(topicName, headers, bytes);
      if (genericObject instanceof GenericData.Record avroRecord) {
        // Use AVRO's native JSON encoder which preserves union type information
        // See https://github.com/confluentinc/ide-sidecar/issues/417 for more information
        var writer = new GenericDatumWriter<>(avroRecord.getSchema());
        var jsonEncoder = EncoderFactory.get().jsonEncoder(avroRecord.getSchema(), outputStream);
        writer.write(avroRecord, jsonEncoder);
        jsonEncoder.flush();

        // Parse the JSON string directly using Jackson's ObjectMapper
        var jsonString = outputStream.toString(StandardCharsets.UTF_8);
        return OBJECT_MAPPER.readTree(jsonString);
      } else {
        return OBJECT_MAPPER.valueToTree(genericObject);
      }
    } catch (IOException e) {
      throw new RuntimeException("Failed to deserialize Avro-encoded bytes", e);
    }
  }

  /**
   * Handles deserialization of Protobuf-encoded bytes.
   *
   * @param bytes   The Protobuf-encoded bytes to deserialize.
   * @param sr      The SchemaRegistryClient used for deserialization.
   * @param isKey   Whether the bytes are a key or value.
   * @param headers The Kafka record headers (may contain schema ID).
   * @return The deserialized JsonNode.
   */
  private JsonNode handleProtobuf(
      byte[] bytes,
      String topicName,
      SchemaRegistryClient sr,
      boolean isKey,
      Headers headers
  ) throws JsonProcessingException, InvalidProtocolBufferException {
    try (var protobufDeserializer = new KafkaProtobufDeserializer<>(sr)) {
      protobufDeserializer.configure(SERDE_CONFIGS, isKey);
      var protobufMessage = (DynamicMessage) protobufDeserializer.deserialize(topicName, headers, bytes);

      // Add the message and its nested types to the type registry
      // used by the JsonFormat printer.
      var typeRegistry = JsonFormat.TypeRegistry
          .newBuilder()
          .add(protobufMessage.getDescriptorForType())
          .add(protobufMessage.getDescriptorForType().getNestedTypes())
          .build();
      var printer = JsonFormat
          .printer()
          .usingTypeRegistry(typeRegistry)
          .includingDefaultValueFields()
          .preservingProtoFieldNames();
      var jsonString = printer.print(protobufMessage);
      return OBJECT_MAPPER.readTree(jsonString);
    }
  }

  /**
   * Handles deserialization of JSON Schema-encoded bytes.
   *
   * @param bytes   The JSON Schema-encoded bytes to deserialize.
   * @param sr      The SchemaRegistryClient used for deserialization.
   * @param isKey   Whether the bytes are a key or value.
   * @param headers The Kafka record headers (may contain schema ID).
   * @return The deserialized JsonNode.
   */
  private JsonNode handleJson(
      byte[] bytes,
      String topicName,
      SchemaRegistryClient sr,
      boolean isKey,
      Headers headers
  ) {
    try (var jsonSchemaDeserializer = new KafkaJsonSchemaDeserializer<>(sr)) {
      jsonSchemaDeserializer.configure(SERDE_CONFIGS, isKey);
      var jsonSchemaResult = jsonSchemaDeserializer.deserialize(topicName, headers, bytes);
      return OBJECT_MAPPER.valueToTree(jsonSchemaResult);
    }
  }

  /**
   * Parses a byte array into a JsonNode, handling various data formats.
   *
   * <p>The deserialization follows this priority order:
   * <ol>
   *   <li>If bytes are null or empty, return appropriate trivial result</li>
   *   <li>If headers contain a schema GUID, use it to fetch the schema from the registry</li>
   *   <li>If bytes start with the magic byte and contain a schema ID, use it to fetch the schema</li>
   *   <li>Otherwise, decode the bytes as plain JSON, UTF-8 string, or raw bytes</li>
   * </ol>
   *
   * @param bytes                The byte array to parse
   * @param schemaRegistryClient The SchemaRegistryClient used for deserialization of Schema
   *                             Registry encoded data
   * @param context              The message viewer context.
   * @param isKey                Whether the data is a key or value
   * @param encoderOnFailure     A function to apply to the byte array if deserialization fails.
   * @param headers              The Kafka record headers (may contain schema GUID).
   * @return A DecodedResult containing the decoded data and any error message
   */
  public DecodedResult deserialize(
      byte[] bytes,
      SchemaRegistryClient schemaRegistryClient,
      KafkaRestProxyContext
          <SimpleConsumeMultiPartitionRequest, SimpleConsumeMultiPartitionResponse> context,
      boolean isKey,
      Optional<Function<byte[], byte[]>> encoderOnFailure,
      Headers headers
  ) {
    // Handle null and empty bytes
    if (bytes == null) {
      return new DecodedResult(NullNode.getInstance(), null, null);
    }
    if (bytes.length == 0) {
      return new DecodedResult(new TextNode(""), null, null);
    }

    // Try to deserialize with a schema if available
    // Priority 1: Schema GUID from headers
    // Priority 2: Schema ID from raw bytes
    var schemaGuid = getSchemaGuidFromHeaders(headers, isKey);
    var schemaId = getSchemaIdFromRawBytes(bytes);
    var hasSchemaInfo = schemaGuid.isPresent() || schemaId.isPresent();
    if (schemaRegistryClient != null && hasSchemaInfo) {
      return deserializeWithSchema(
          bytes,
          schemaRegistryClient,
          context,
          isKey,
          encoderOnFailure,
          headers,
          schemaGuid,
          schemaId
      );
    }

    // In the absence of any schema info, try to decode as JSON data
    var wrappedJson = safeRead(bytes);
    return new DecodedResult(
        wrappedJson.data(),
        schemaRegistryClient == null && hasSchemaInfo
            ? "The value references a schema but no schema registry is available"
            : null,
        new KeyOrValueMetadata(null, null, wrappedJson.dataFormat())
    );
  }

  /**
   * Deserializes bytes using schema information from either GUID or ID.
   */
  private DecodedResult deserializeWithSchema(
      byte[] bytes,
      SchemaRegistryClient schemaRegistryClient,
      KafkaRestProxyContext
          <SimpleConsumeMultiPartitionRequest, SimpleConsumeMultiPartitionResponse> context,
      boolean isKey,
      Optional<Function<byte[], byte[]>> encoderOnFailure,
      Headers headers,
      Optional<UUID> schemaGuid,
      Optional<Integer> schemaId
  ) {
    String connectionId = context.getConnectionId();

    // Check if schema retrieval has failed recently
    if (schemaId.isPresent() || schemaGuid.isPresent()) {
      var error = schemaErrors.readSchemaIdByConnectionId(
          connectionId,
          context.getClusterId(),
          schemaId,
          schemaGuid
      );
      if (error != null) {
        return new DecodedResult(
            onFailure(encoderOnFailure, bytes).data,
            error.message()
        );
      }
    }

    var schemaFetched = false;
    try {
      // The Schema Registry client owns the retries (SidecarRestService: max.retries, backoff and
      // Retry-After), so one schema ID costs at most 1 + max.retries requests.
      var parsedSchema = withinTimeout("Schema fetch", connectionId,
          () -> schemaGuid.isPresent()
              ? schemaRegistryClient.getSchemaByGuid(schemaGuid.get().toString(), null)
              : schemaRegistryClient.getSchemaById(schemaId.orElseThrow())
      );
      schemaFetched = true;

      var schemaType = SchemaFormat.fromSchemaType(parsedSchema.schemaType());
      var topicName = context.getTopicName();
      // decoding can look schemas up again (by subject, or for references), so it gets the same
      // timeout, starting now: sharing the fetch's would fail a decode after a slow fetch
      var deserializedJsonNode = withinTimeout("Decoding", connectionId,
          () -> switch (schemaType) {
            case AVRO -> handleAvro(bytes, topicName, schemaRegistryClient, isKey, headers);
            case PROTOBUF ->
                handleProtobuf(bytes, topicName, schemaRegistryClient, isKey, headers);
            case JSON -> handleJson(bytes, topicName, schemaRegistryClient, isKey, headers);
          }
      );
      return RecordDeserializerDecodedResultBuilder
          .builder()
          .value(deserializedJsonNode)
          .metadata(
              new KeyOrValueMetadata(
                  schemaId.orElse(null),
                  schemaGuid.orElse(null),
                  DataFormat.fromSchemaFormat(schemaType)
              )
          )
          .build();
    } catch (Exception e) {
      // the fetch and decoding run on a worker, whose failures arrive wrapped
      var failure = e instanceof CompletionException completion && completion.getCause() != null
          ? completion.getCause()
          : e;
      if (failure instanceof Error error) {
        throw error;
      }
      var exc = unwrap(failure);
      if (exc instanceof RestClientException
          // a 429 during decoding: the serde maps it to this, keeping no cause (other statuses keep
          // the RestClientException as their cause)
          || exc instanceof ThrottlingQuotaExceededException
          || isNetworkRelatedException(exc)
          || exc instanceof TimeoutException) {
        // IMPORTANT: We must cache RestClientException, network-related IOExceptions, and
        //            timeouts, to prevent the sidecar from bombarding the Schema Registry
        //            servers with requests for every consumed message when we encounter a
        //            schema fetch error.
        var reason = !schemaFetched
            ? describeFetchFailure(exc)
            : exc instanceof TimeoutException
                ? "decoding timed out after %s"
                    .formatted(TimeUtil.humanReadableDuration(schemaFetchTimeout))
                : null;
        var error = cacheSchemaFetchError(exc, reason, schemaId, schemaGuid, context);
        var wrappedJson = onFailure(encoderOnFailure, bytes);
        return new DecodedResult(
            wrappedJson.data(),
            error.message(),
            new KeyOrValueMetadata(
                schemaId.orElse(null),
                schemaGuid.orElse(null),
                wrappedJson.dataFormat()
            )
        );
      } else if (exc instanceof SerializationException || exc instanceof IOException) {
        // We don't cache SerializationException because it's not a schema fetch error
        // but rather a deserialization error, scoped to the specific message.
        Log.errorf(failure, "Failed to deserialize record. " +
            "Returning raw encoded base64 data instead.");
        var wrappedJson = onFailure(encoderOnFailure, bytes);
        return new DecodedResult(
            wrappedJson.data(),
            // the viewer shows this, and the log filter doesn't reach it
            UriUtil.redactUrls(failure.getMessage()),
            new KeyOrValueMetadata(
                schemaId.orElse(null),
                schemaGuid.orElse(null),
                wrappedJson.dataFormat()
            )
        );
      }
      // If we reach this point, we have an unexpected exception, so we log and rethrow it.
      Log.error(failure);
      throw new RuntimeException("Failed to deserialize record", failure);
    }
  }

  private boolean isRetryableException(Throwable throwable) {
    var exc = unwrap(throwable);
    if (exc instanceof RetryAfterException) {
      // the client didn't wait out the server's Retry-After; its own message says why
      return false;
    }
    return (
        isNetworkRelatedException(exc) ||
            (exc instanceof RestClientException
                && isRestClientExceptionRetryable((RestClientException) exc)
            ));
  }

  private boolean isNetworkRelatedException(Throwable e) {
    // SocketException covers refused connections (ConnectException), resets, and a server that
    // closes the connection before answering
    return (
        e instanceof SocketException
            || e instanceof SocketTimeoutException
            || e instanceof UnknownHostException
            || e instanceof UnknownServiceException
    );
  }

  private boolean isRestClientExceptionRetryable(RestClientException e) {
    // Adapted from io.confluent.kafka.schemaregistry.client.rest.RestService#isRetriable
    var status = e.getStatus();
    var isClientErrorToIgnore = (
        status == HttpResponseStatus.REQUEST_TIMEOUT.code()
            || status == HttpResponseStatus.TOO_MANY_REQUESTS.code()
    );
    var isServerErrorToIgnore = (
        status == HttpResponseStatus.BAD_GATEWAY.code()
            || status == HttpResponseStatus.SERVICE_UNAVAILABLE.code()
            || status == HttpResponseStatus.GATEWAY_TIMEOUT.code()
    );
    return isClientErrorToIgnore || isServerErrorToIgnore;
  }

  public DecodedResult deserialize(
      byte[] bytes,
      SchemaRegistryClient schemaRegistryClient,
      KafkaRestProxyContext
          <SimpleConsumeMultiPartitionRequest, SimpleConsumeMultiPartitionResponse> context,
      boolean isKey
  ) {
    return deserialize(bytes, schemaRegistryClient, context, isKey, Optional.empty(), null);
  }

  public DecodedResult deserialize(
      byte[] bytes,
      SchemaRegistryClient schemaRegistryClient,
      KafkaRestProxyContext
          <SimpleConsumeMultiPartitionRequest, SimpleConsumeMultiPartitionResponse> context,
      boolean isKey,
      Optional<Function<byte[], byte[]>> encoderOnFailure
  ) {
    return deserialize(bytes, schemaRegistryClient, context, isKey, encoderOnFailure, null);
  }

  public DecodedResult deserialize(
      byte[] bytes,
      SchemaRegistryClient schemaRegistryClient,
      KafkaRestProxyContext
          <SimpleConsumeMultiPartitionRequest, SimpleConsumeMultiPartitionResponse> context,
      boolean isKey,
      Headers headers
  ) {
    return deserialize(bytes, schemaRegistryClient, context, isKey, Optional.empty(), headers);
  }

  private SchemaErrors.Error cacheSchemaFetchError(
      Throwable e,
      String reason,
      Optional<Integer> schemaId,
      Optional<UUID> schemaGuid,
      KafkaRestProxyContext
          <SimpleConsumeMultiPartitionRequest, SimpleConsumeMultiPartitionResponse> context
  ) {
    var retryTime = Instant.now().plus(CACHE_FAILED_SCHEMA_ID_FETCH_DURATION);
    var timeFormatter = DateTimeFormatter.ofPattern("HH:mm:ss")
        .withZone(ZoneId.systemDefault());
    // a timeout carries no message of its own, and other failures need no reason; the viewer
    // shows this, and the log filter doesn't reach it
    var detail = UriUtil.redactUrls(Stream.of(reason, e.getMessage())
        .filter(Objects::nonNull)
        .collect(Collectors.joining(": ")));
    // at DEBUG when the Schema Registry client already logged giving up on it at ERROR. A 429
    // only gets past that client as a give-up, and the serde rewraps one without its cause.
    var alreadyLogged =
        SidecarRestService.loggedGivingUp(e) || e instanceof ThrottlingQuotaExceededException;
    Log.logf(
        alreadyLogged ? Logger.Level.DEBUG : Logger.Level.ERROR,
        e,
        "Schema fetch for ID=%s GUID=%s failed: %s. Will try again in %d seconds at %s.",
        schemaId.orElse(null),
        schemaGuid.orElse(null),
        detail,
        CACHE_FAILED_SCHEMA_ID_FETCH_DURATION.getSeconds(),
        timeFormatter.format(retryTime)
    );
    var error = new SchemaErrors.Error(
        "Failed to retrieve schema with ID=%d GUID=%s: %s".formatted(
            schemaId.orElse(null),
            schemaGuid.orElse(null),
            detail
        )
    );
    schemaErrors.writeSchemaIdByConnectionId(
        context.getConnectionId(),
        schemaId,
        schemaGuid,
        context.getClusterId(),
        error
    );
    return error;
  }

  /**
   * Run {@code call} on a worker and wait for it until the schema-fetch timeout. Its requests and
   * the waits between their retries end by then too, but waiting for the client's lock, which
   * another lookup can hold, doesn't, hence the worker. A failure after the timeout is logged as
   * {@code what}'s.
   */
  private <T> T withinTimeout(
      String what,
      String connectionId,
      SidecarRestService.SchemaRegistryCall<T> call
  ) {
    var deadline = Instant.now().plus(schemaFetchTimeout);
    var result = new CompletableFuture<T>();
    Infrastructure.getDefaultWorkerPool().execute(() -> {
      try {
        result.complete(SidecarRestService.withDeadline(deadline, call));
      } catch (Throwable e) {
        if (!result.completeExceptionally(e)) {
          logLateFailure(what, connectionId, e);
        }
      }
    });
    return result.orTimeout(schemaFetchTimeout.toMillis(), TimeUnit.MILLISECONDS).join();
  }

  /**
   * Log a lookup that failed after its timeout already ended the wait, once: the Schema Registry
   * client may have logged it already when it gave up.
   */
  private void logLateFailure(String what, String connectionId, Throwable e) {
    var message = "%s for connection %s failed after its %s timeout: %s";
    var timeout = TimeUtil.humanReadableDuration(schemaFetchTimeout);
    if (SidecarRestService.loggedGivingUp(e)) {
      Log.debugf(e, message, what, connectionId, timeout, e.getMessage());
    } else {
      Log.errorf(e, message, what, connectionId, timeout, e.getMessage());
    }
  }

  /**
   * Say why the schema fetch stopped when it timed out or ran out of retries, or return null when
   * it failed outright.
   */
  private String describeFetchFailure(Throwable e) {
    if (e instanceof TimeoutException) {
      return "timed out after %s".formatted(TimeUtil.humanReadableDuration(schemaFetchTimeout));
    }
    if (isRetryableException(e)) {
      return "gave up";
    }
    return null;
  }

  record WrappedJson(
      JsonNode data,
      DataFormat dataFormat
  ) {

  }

  /**
   * Interpret the bytes safely. This is the order in which we try to interpret the bytes: 1. Try to
   * read the bytes as a JSON value (object, array, string, number, boolean, or null). 2. If the
   * bytes are not valid JSON, try to read them as a UTF-8 string. 3. If the bytes are not valid
   * UTF-8, encode them as a base64 string in a JSON object with a single field named "__raw__".
   *
   * @param bytes The byte array to interpret.
   * @return A {@link WrappedJson} object containing the interpreted data and whether it's JSON or
   * raw bytes.
   */
  private static WrappedJson safeRead(byte[] bytes) {
    try {
      return new WrappedJson(
          OBJECT_MAPPER.readTree(bytes),
          DataFormat.JSON
      );
    } catch (IOException e) {
      return handleNonJsonBytes(bytes);
    }
  }

  /**
   * Try to read the byte array as a valid UTF-8 string, or encode it as a base64 string if it's not
   * valid UTF-8.
   *
   * @param bytes The non-JSON byte array to interpret.
   * @return A WrappedJson object containing the interpreted data and whether it's JSON or raw
   * bytes.
   */
  private static WrappedJson handleNonJsonBytes(byte[] bytes) {
    try {
      return new WrappedJson(
          TextNode.valueOf(ByteArrayJsonUtil.asUTF8String(bytes)),
          DataFormat.UTF8_STRING
      );
    } catch (CharacterCodingException ex) {
      // The bytes are not valid JSON or UTF-8, so we encode them as a base64 string.
      return new WrappedJson(ByteArrayJsonUtil.asJsonNode(bytes), DataFormat.RAW_BYTES);
    }
  }

  private static WrappedJson onFailure(
      Optional<Function<byte[], byte[]>> encoderOnFailure, byte[] bytes
  ) {
    return safeRead(encoderOnFailure.orElse(Function.identity()).apply(bytes));
  }
}
