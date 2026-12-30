package io.confluent.idesidecar.restapi.clients;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.github.benmanes.caffeine.cache.Ticker;
import io.quarkus.test.junit.QuarkusTest;
import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

// Quarkus, because the TTL is read from the application config
@QuarkusTest
class SchemaErrorsTest {

  private static final String CLUSTER_ID = "lsrc-123";
  private static final Optional<Integer> SCHEMA_ID = Optional.of(100001);
  // how often a record with the failed schema arrives
  private static final Duration RECORD_INTERVAL = Duration.ofSeconds(5);

  private final AtomicLong nanos = new AtomicLong();
  private final SchemaErrors schemaErrors = new SchemaErrors() {
    @Override
    Ticker ticker() {
      return nanos::get;
    }
  };
  private final String connectionId = "connection-" + UUID.randomUUID();

  @Test
  void aCachedErrorShouldExpireOnScheduleEvenWhileItKeepsBeingRead() {
    var ttl = schemaErrors.errorTtl();
    schemaErrors.writeSchemaIdByConnectionId(
        connectionId, SCHEMA_ID, Optional.empty(), CLUSTER_ID, new SchemaErrors.Error("failed")
    );

    // a viewer decoding records with that schema reads the error until its TTL is up
    var elapsed = Duration.ZERO;
    while (elapsed.plus(RECORD_INTERVAL).compareTo(ttl) < 0) {
      elapsed = advance(RECORD_INTERVAL, elapsed);
      assertNotNull(read(), "expired early, " + elapsed + " after it was cached");
    }
    advance(ttl.minus(elapsed), elapsed);

    assertNull(read(), "still cached " + ttl + " after it was written");
  }

  private Duration advance(Duration by, Duration elapsed) {
    nanos.addAndGet(by.toNanos());
    return elapsed.plus(by);
  }

  private SchemaErrors.Error read() {
    return schemaErrors.readSchemaIdByConnectionId(
        connectionId, CLUSTER_ID, SCHEMA_ID, Optional.empty()
    );
  }
}
