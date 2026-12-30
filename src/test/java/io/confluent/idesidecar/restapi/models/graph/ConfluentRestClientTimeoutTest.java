package io.confluent.idesidecar.restapi.models.graph;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.github.tomakehurst.wiremock.client.WireMock;
import io.confluent.idesidecar.restapi.testutil.ShortWebClientTimeoutProfile;
import io.confluent.idesidecar.restapi.util.WebClientFactory;
import io.quarkiverse.wiremock.devservice.ConnectWireMock;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.smallrye.mutiny.Uni;
import io.vertx.core.MultiMap;
import jakarta.inject.Inject;
import java.time.Duration;
import java.time.Instant;
import java.util.function.Function;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Fetches through {@link ConfluentRestClient} give up on a server that stops answering.
 */
@QuarkusTest
@ConnectWireMock
@TestProfile(ShortWebClientTimeoutProfile.class)
class ConfluentRestClientTimeoutTest {

  @Inject
  WebClientFactory webClientFactory;

  @ConfigProperty(name = "quarkus.wiremock.devservices.port")
  int wireMockPort;

  WireMock wireMock;

  @AfterEach
  void tearDown() {
    wireMock.removeMappings();
  }

  @Test
  void getItemShouldFailWhenTheServerStalls() {
    wireMock.register(WireMock.get("/stalled-item").willReturn(
        WireMock.aResponse()
            .withStatus(200)
            .withFixedDelay(ShortWebClientTimeoutProfile.STALL_MS)
            .withBody("{}")
    ));
    var client = new ConfluentRestClient() {
    };
    client.webClientFactory = webClientFactory;
    var url = "http://localhost:%d/stalled-item".formatted(wireMockPort);
    var started = System.nanoTime();

    var thrown = assertThrows(
        ExecutionException.class,
        () -> client
            .getItem(MultiMap.caseInsensitiveMultiMap(), url, (itemUrl, json) -> json)
            .subscribeAsCompletionStage()
            .get(10, TimeUnit.SECONDS)
    );

    var elapsed = Duration.ofNanos(System.nanoTime() - started);
    assertTrue(
        elapsed.toMillis() >= ShortWebClientTimeoutProfile.REQUEST_TIMEOUT_MS,
        "gave up before the timeout: " + elapsed
    );
    assertTrue(
        elapsed.toMillis() < ShortWebClientTimeoutProfile.GIVE_UP_WITHIN_MS,
        "took " + elapsed
    );
    assertInstanceOf(TimeoutException.class, thrown.getCause());
  }

  @Test
  void timeoutMsShouldLeaveTheDefaultWithoutADeadline() {
    // 0 means the request timeout from config
    assertEquals(0, ConfluentRestClient.timeoutMs(null, Instant.now()));
  }

  @Test
  void timeoutMsShouldBeTheDefaultWhenTheDeadlineIsFurther() {
    var now = Instant.now();

    var timeoutMs = ConfluentRestClient.timeoutMs(now.plusSeconds(60), now);

    assertEquals(ShortWebClientTimeoutProfile.REQUEST_TIMEOUT_MS, timeoutMs);
  }

  @Test
  void timeoutMsShouldBeTheDefaultForADeadlineTooFarToCountInNanoseconds() {
    var now = Instant.now();

    // more than a long's worth of nanoseconds away
    var timeoutMs = ConfluentRestClient.timeoutMs(now.plusMillis(10_000_000_000_000L), now);

    assertEquals(ShortWebClientTimeoutProfile.REQUEST_TIMEOUT_MS, timeoutMs);
  }

  @Test
  void timeoutMsShouldEndTheRequestNoSoonerThanTheDeadline() {
    var now = Instant.now();

    // rounded up, so the request isn't cut off a fraction of a millisecond early
    var timeoutMs = ConfluentRestClient.timeoutMs(now.plusNanos(500_900_000), now);

    assertEquals(501, timeoutMs);
  }

  @Test
  void getItemShouldNotSendARequestWhoseDeadlineHasPassed() {
    wireMock.register(WireMock.get("/late-item").willReturn(
        WireMock.aResponse().withStatus(200).withBody("{}")
    ));
    var client = new ConfluentRestClient() {
      @Override
      protected <T> Uni<T> wrapRequest(String url, Function<Instant, Uni<T>> attempt) {
        return attempt.apply(Instant.now().minusSeconds(1));
      }
    };
    client.webClientFactory = webClientFactory;
    var url = "http://localhost:%d/late-item".formatted(wireMockPort);

    var thrown = assertThrows(
        ExecutionException.class,
        () -> client
            .getItem(MultiMap.caseInsensitiveMultiMap(), url, (itemUrl, json) -> json)
            .subscribeAsCompletionStage()
            .get(10, TimeUnit.SECONDS)
    );

    assertInstanceOf(TimeoutException.class, thrown.getCause());
    wireMock.verifyThat(0, WireMock.getRequestedFor(WireMock.urlPathEqualTo("/late-item")));
  }
}
