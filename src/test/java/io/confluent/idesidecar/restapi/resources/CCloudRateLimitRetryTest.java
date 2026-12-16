package io.confluent.idesidecar.restapi.resources;

import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static io.confluent.idesidecar.restapi.testutil.QueryResourceUtil.queryGraphQLRaw;
import static io.confluent.idesidecar.restapi.util.ResourceIOUtil.loadResource;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.github.tomakehurst.wiremock.client.ResponseDefinitionBuilder;
import com.github.tomakehurst.wiremock.client.WireMock;
import com.github.tomakehurst.wiremock.matching.RequestPatternBuilder;
import com.github.tomakehurst.wiremock.stubbing.Scenario;
import io.confluent.idesidecar.restapi.models.ConnectionSpec.ConnectionType;
import io.confluent.idesidecar.restapi.models.graph.ConfluentRestClient;
import io.confluent.idesidecar.restapi.testutil.LogCapture;
import io.confluent.idesidecar.restapi.testutil.NoAccessFilterProfile;
import io.confluent.idesidecar.restapi.util.CCloudApiRateLimiter;
import io.quarkiverse.wiremock.devservice.ConnectWireMock;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import jakarta.inject.Inject;
import java.time.Duration;
import java.util.List;
import java.util.logging.Level;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Integration test verifying that 429 responses from CCloud APIs are handled with retry, that
 * rate-limit response headers are used for adaptive throttling, and that other error status codes
 * are propagated correctly.
 */
@QuarkusTest
@ConnectWireMock
@TestProfile(NoAccessFilterProfile.class)
public class CCloudRateLimitRetryTest extends ConfluentQueryResourceTestBase {

  private static final String UNAVAILABLE_BODY =
      "{\"errors\":[{\"status\":\"503\",\"detail\":\"Service Unavailable\"}]}";

  private static final String CONNECTION_ID = "ccloud-retry-test";
  private static final String ENVIRONMENTS_QUERY = """
      {
        ccloudConnectionById(id: "%s") {
          id
          environments {
            id
          }
        }
      }
      """.formatted(CONNECTION_ID);
  private String bearerToken;

  @Inject
  CCloudApiRateLimiter rateLimiter;

  @BeforeEach
  void setup() {
    super.setup();
    // limiter is @ApplicationScoped: clear leftover state from prior @Test methods so direct
    // assertions on getLatestState() / inflight count aren't polluted across tests
    rateLimiter.reset();

    ccloudTestUtil.createAuthedConnection(
        CONNECTION_ID,
        "CCloud Retry Test",
        ConnectionType.CCLOUD
    );
    bearerToken = ccloudTestUtil.getControlPlaneToken(CONNECTION_ID);

    // always register the org mock (environments query doesn't need it to fail)
    ccloudTestUtil.expectSuccessfulCCloudGet(
        orgListUri,
        bearerToken,
        "ccloud-resources-mock-responses/list-organizations.json"
    );
  }

  @AfterEach
  void afterEach() {
    super.afterEach();
  }

  /**
   * Verifies that when the environments endpoint returns 429 on the first attempt and 200 on the
   * second, the GraphQL query succeeds transparently. Both responses include rate-limit headers
   * so the adaptive limiter can update its state.
   */
  @Test
  void shouldRetryOnEnv429AndSucceed() {
    // arrange: first call to env list returns 429 with rate-limit headers,
    // second returns 200 with healthy remaining quota
    wireMock.register(
        WireMock
            .get(uriUtil.getPath(envListUri))
            .withHeader("Authorization", equalTo("Bearer %s".formatted(bearerToken)))
            .inScenario("env-rate-limit")
            .whenScenarioStateIs(Scenario.STARTED)
            .willReturn(
                WireMock.aResponse()
                    .withStatus(429)
                    .withHeader("Retry-After", "1")
                    .withHeader("X-RateLimit-Limit", "10")
                    .withHeader("X-RateLimit-Remaining", "0")
                    .withHeader("X-RateLimit-Reset", "1")
                    .withBody("{\"error\":{\"message\":\"Rate limit exceeded\"}}")
            )
            .willSetStateTo("retried")
    );
    wireMock.register(
        WireMock
            .get(uriUtil.getPath(envListUri))
            .withHeader("Authorization", equalTo("Bearer %s".formatted(bearerToken)))
            .inScenario("env-rate-limit")
            .whenScenarioStateIs("retried")
            .willReturn(
                WireMock.aResponse()
                    .withStatus(200)
                    .withHeader("X-RateLimit-Limit", "10")
                    .withHeader("X-RateLimit-Remaining", "9")
                    .withHeader("X-RateLimit-Reset", "60")
                    .withBody(
                        loadResource("ccloud-resources-mock-responses/list-environments.json")
                    )
            )
    );

    // act + assert: query for environments succeeds after retry
    queryGraphQLRaw(ENVIRONMENTS_QUERY)
        .body("data.ccloudConnectionById.environments", notNullValue())
        .body("data.ccloudConnectionById.environments", hasSize(2));
  }

  /**
   * Verifies that successful responses with rate-limit headers are processed correctly and the
   * query succeeds.
   */
  @Test
  void shouldSucceedWithRateLimitHeaders() {
    // arrange: env list returns 200 with rate-limit headers
    wireMock.register(
        WireMock
            .get(uriUtil.getPath(envListUri))
            .withHeader("Authorization", equalTo("Bearer %s".formatted(bearerToken)))
            .willReturn(
                WireMock.aResponse()
                    .withStatus(200)
                    .withHeader("X-RateLimit-Limit", "50")
                    .withHeader("X-RateLimit-Remaining", "45")
                    .withHeader("X-RateLimit-Reset", "60")
                    .withBody(
                        loadResource("ccloud-resources-mock-responses/list-environments.json")
                    )
            )
    );

    // act
    var response = queryGraphQLRaw(ENVIRONMENTS_QUERY);

    // assert: the query succeeds, and the one page's headers pace the environments endpoint
    response
        .body("data.ccloudConnectionById.environments", notNullValue())
        .body("data.ccloudConnectionById.environments", hasSize(2));
    var state = rateLimiter.getLatestState(envListUri);
    assertNotNull(state, "no rate-limit state for " + envListUri);
    assertEquals(45, state.remaining());
  }

  /**
   * Verifies that a non-429 error (e.g. 500) is NOT retried and propagates as an error.
   */
  @Test
  void shouldNotRetryOn500() {
    // arrange: env list always returns 500
    wireMock.register(
        WireMock
            .get(uriUtil.getPath(envListUri))
            .withHeader("Authorization", equalTo("Bearer %s".formatted(bearerToken)))
            .willReturn(
                WireMock.aResponse()
                    .withStatus(500)
                    .withBody(
                        "{\"errors\":[{\"status\":\"500\",\"detail\":\"Internal Server Error\"}]}"
                    )
            )
    );

    wireMock.resetRequests();

    // act + assert: query returns errors (no retry for 500)
    queryGraphQLRaw(ENVIRONMENTS_QUERY)
        .body("errors", notNullValue())
        .body("errors[0].message", notNullValue());
    wireMock.verifyThat(1, envListRequests());
  }

  @Test
  void shouldRetryOn503AndSucceed() {
    // arrange: one 503, then success
    wireMock.register(
        WireMock
            .get(uriUtil.getPath(envListUri))
            .withHeader("Authorization", equalTo("Bearer %s".formatted(bearerToken)))
            .inScenario("env-unavailable")
            .whenScenarioStateIs(Scenario.STARTED)
            .willReturn(WireMock.aResponse().withStatus(503).withBody(UNAVAILABLE_BODY))
            .willSetStateTo("recovered")
    );
    wireMock.register(
        WireMock
            .get(uriUtil.getPath(envListUri))
            .withHeader("Authorization", equalTo("Bearer %s".formatted(bearerToken)))
            .inScenario("env-unavailable")
            .whenScenarioStateIs("recovered")
            .willReturn(WireMock.aResponse()
                .withStatus(200)
                .withBody(loadResource("ccloud-resources-mock-responses/list-environments.json")))
    );
    wireMock.resetRequests();

    try (var logs = LogCapture.ofPackage(ConfluentRestClient.class)) {
      queryGraphQLRaw(ENVIRONMENTS_QUERY)
          .body("data.ccloudConnectionById.environments", hasSize(2));

      // a 503 a retry got past isn't worth an INFO or ERROR line per attempt
      assertEquals(
          List.of(),
          logs.messagesAtLeast(Level.INFO).stream()
              .filter(message -> message.contains("response payload"))
              .toList()
      );
    }
    wireMock.verifyThat(2, envListRequests());
  }

  @Test
  void shouldRetryABodyless503AndSucceed() {
    // arrange: one 503 with no body, as a gateway sends, then success
    stubOne503ThenSuccess(WireMock.aResponse().withStatus(503));

    queryGraphQLRaw(ENVIRONMENTS_QUERY)
        .body("data.ccloudConnectionById.environments", hasSize(2));

    wireMock.verifyThat(2, envListRequests());
  }

  @Test
  void shouldRetryA503WithAnErrorBodyOfAnotherShapeAndSucceed() {
    // arrange: one 503 whose message is an object rather than a string, then success
    stubOne503ThenSuccess(
        WireMock.aResponse()
            .withStatus(503)
            .withBody("{\"error_code\":503,\"message\":{\"detail\":\"busy\"}}")
    );

    queryGraphQLRaw(ENVIRONMENTS_QUERY)
        .body("data.ccloudConnectionById.environments", hasSize(2));

    wireMock.verifyThat(2, envListRequests());
  }

  private void stubOne503ThenSuccess(ResponseDefinitionBuilder unavailable) {
    wireMock.register(
        WireMock
            .get(uriUtil.getPath(envListUri))
            .withHeader("Authorization", equalTo("Bearer %s".formatted(bearerToken)))
            .inScenario("env-unavailable")
            .whenScenarioStateIs(Scenario.STARTED)
            .willReturn(unavailable)
            .willSetStateTo("recovered")
    );
    wireMock.register(
        WireMock
            .get(uriUtil.getPath(envListUri))
            .withHeader("Authorization", equalTo("Bearer %s".formatted(bearerToken)))
            .inScenario("env-unavailable")
            .whenScenarioStateIs("recovered")
            .willReturn(WireMock.aResponse()
                .withStatus(200)
                .withBody(loadResource("ccloud-resources-mock-responses/list-environments.json")))
    );
    wireMock.resetRequests();
  }

  @Test
  void shouldFailWithTheLast503AfterRetriesRunOut() {
    // arrange: always 503
    wireMock.register(
        WireMock
            .get(uriUtil.getPath(envListUri))
            .withHeader("Authorization", equalTo("Bearer %s".formatted(bearerToken)))
            .willReturn(WireMock.aResponse().withStatus(503).withBody(UNAVAILABLE_BODY))
    );
    wireMock.resetRequests();

    // the same error as without retries, not the retry wrapper
    queryGraphQLRaw(ENVIRONMENTS_QUERY)
        .body("errors[0].message", containsString("Service Unavailable"))
        .body("errors[0].message", not(containsString("retry-after")));

    // 1 try and the test profile's 3 retries
    wireMock.verifyThat(4, envListRequests());
  }

  @Test
  void shouldNotRetryOn404() {
    // arrange
    wireMock.register(
        WireMock
            .get(uriUtil.getPath(envListUri))
            .withHeader("Authorization", equalTo("Bearer %s".formatted(bearerToken)))
            .willReturn(WireMock.aResponse()
                .withStatus(404)
                .withBody("{\"errors\":[{\"status\":\"404\",\"detail\":\"Not Found\"}]}"))
    );
    wireMock.resetRequests();

    // act
    var response = queryGraphQLRaw(ENVIRONMENTS_QUERY);

    // assert
    response.body("errors", notNullValue());
    wireMock.verifyThat(1, envListRequests());
  }

  private RequestPatternBuilder envListRequests() {
    return WireMock.getRequestedFor(WireMock.urlPathEqualTo(uriUtil.getPath(envListUri)));
  }

  /**
   * Verifies that a persistent 429 (all retries exhausted) surfaces as a GraphQL error rather
   * than hanging indefinitely.
   */
  @Test
  void shouldFailAfterMaxRetriesOn429() {
    // arrange: env list always returns 429 with rate-limit headers
    wireMock.register(
        WireMock
            .get(uriUtil.getPath(envListUri))
            .withHeader("Authorization", equalTo("Bearer %s".formatted(bearerToken)))
            .willReturn(
                WireMock.aResponse()
                    .withStatus(429)
                    .withHeader("Retry-After", "1")
                    .withHeader("X-RateLimit-Limit", "10")
                    .withHeader("X-RateLimit-Remaining", "0")
                    .withHeader("X-RateLimit-Reset", "1")
                    .withBody("{\"error\":{\"message\":\"Rate limit exceeded\"}}")
            )
    );

    // act + assert: query returns errors after retries exhausted
    queryGraphQLRaw(ENVIRONMENTS_QUERY)
        .body("errors", notNullValue())
        .body("errors[0].message", notNullValue());
  }

  /**
   * Verifies that a persistent 429 is surfaced as a GraphQL DataFetchingException whose message
   * says the request was rate limited.
   */
  @Test
  void shouldSurfaceRateLimitAsDataFetchingException() {
    // arrange: always 429 with Retry-After: 30
    wireMock.register(
        WireMock
            .get(uriUtil.getPath(envListUri))
            .withHeader("Authorization", equalTo("Bearer %s".formatted(bearerToken)))
            .willReturn(
                WireMock.aResponse()
                    .withStatus(429)
                    .withHeader("Retry-After", "30")
                    .withHeader("X-RateLimit-Limit", "10")
                    .withHeader("X-RateLimit-Remaining", "0")
                    .withHeader("X-RateLimit-Reset", "30")
                    .withBody("{\"error\":{\"message\":\"Rate limit exceeded\"}}")
            )
    );

    wireMock.resetRequests();
    var started = System.nanoTime();

    queryGraphQLRaw(ENVIRONMENTS_QUERY)
        .body("errors", notNullValue())
        .body("errors[0].extensions.classification", is("DataFetchingException"))
        .body("errors[0].message", containsString("Too Many Requests (HTTP 429) from"))
        .body("errors[0].message", containsString("retry-after: 30s"));

    // Retry-After: 30 is past the test profile's 10s retry budget, so it fails without waiting
    var elapsed = Duration.ofNanos(System.nanoTime() - started);
    // 5s leaves slack for a slow machine and is still well short of the 30s wait
    assertTrue(elapsed.toMillis() < 5_000, "waited " + elapsed);
    wireMock.verifyThat(1, WireMock.getRequestedFor(WireMock.urlPathEqualTo(
        uriUtil.getPath(envListUri)
    )));
  }

  @Test
  void shouldSurfaceASpentBudgetInGraphQLErrors() {
    // arrange: the environments fetch stalls past the test profile's 10s retry budget
    wireMock.register(
        WireMock
            .get(uriUtil.getPath(envListUri))
            .withHeader("Authorization", equalTo("Bearer %s".formatted(bearerToken)))
            .willReturn(WireMock.aResponse().withStatus(200).withFixedDelay(12_000))
    );

    // act and assert
    queryGraphQLRaw(ENVIRONMENTS_QUERY)
        .body("errors", notNullValue())
        .body("errors[0].message", containsString("Ran out of the "))
        .body("errors[0].message", containsString("10s retry budget for "));
  }

  @Test
  void shouldWaitRetryAfterBeforeRetrying() {
    // arrange: one 429 asking for 2s, then success
    wireMock.register(
        WireMock
            .get(uriUtil.getPath(envListUri))
            .inScenario("retry-after-wait")
            .withHeader("Authorization", equalTo("Bearer %s".formatted(bearerToken)))
            .whenScenarioStateIs(Scenario.STARTED)
            .willReturn(WireMock.aResponse().withStatus(429).withHeader("Retry-After", "2"))
            .willSetStateTo("rate-limited")
    );
    wireMock.register(
        WireMock
            .get(uriUtil.getPath(envListUri))
            .inScenario("retry-after-wait")
            .withHeader("Authorization", equalTo("Bearer %s".formatted(bearerToken)))
            .whenScenarioStateIs("rate-limited")
            .willReturn(WireMock.aResponse()
                .withStatus(200)
                .withBody(loadResource("ccloud-resources-mock-responses/list-environments.json")))
    );
    var started = System.nanoTime();

    queryGraphQLRaw(ENVIRONMENTS_QUERY)
        .body("data.ccloudConnectionById.environments", hasSize(2));

    var elapsed = Duration.ofNanos(System.nanoTime() - started);
    assertTrue(elapsed.toMillis() >= 2_000, "retried after only " + elapsed);
  }
}
