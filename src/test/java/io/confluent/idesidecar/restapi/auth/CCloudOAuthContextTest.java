package io.confluent.idesidecar.restapi.auth;

import static io.confluent.idesidecar.restapi.util.ResourceIOUtil.loadResource;
import static org.hamcrest.CoreMatchers.containsString;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.tomakehurst.wiremock.client.WireMock;
import com.github.tomakehurst.wiremock.stubbing.Scenario;
import io.confluent.idesidecar.restapi.auth.CCloudOAuthContext.ExchangeControlPlaneTokenRequest;
import io.confluent.idesidecar.restapi.connections.ConnectionStateManager;
import io.confluent.idesidecar.restapi.exceptions.CCloudAuthenticationFailedException;
import io.confluent.idesidecar.restapi.exceptions.TooManyRequestsException;
import io.confluent.idesidecar.restapi.exceptions.TransientServerErrorException;
import io.confluent.idesidecar.restapi.testutil.LogCapture;
import io.confluent.idesidecar.restapi.util.CCloud;
import io.confluent.idesidecar.restapi.util.CCloudApiRateLimiter;
import io.confluent.idesidecar.restapi.util.CCloudTestUtil;
import io.quarkiverse.wiremock.devservice.ConnectWireMock;
import io.quarkus.test.junit.QuarkusTest;
import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.impl.future.FutureInternal;
import io.vertx.junit5.VertxTestContext;
import jakarta.inject.Inject;
import java.net.MalformedURLException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Level;
import java.util.stream.IntStream;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import org.mockito.Mockito;

@QuarkusTest
@ConnectWireMock
class CCloudOAuthContextTest {

  @Inject
  ConnectionStateManager connectionStateManager;

  @Inject
  CCloudApiRateLimiter rateLimiter;

  WireMock wireMock;

  CCloudTestUtil ccloudTestUtil;

  private static final int AWAIT_COMPLETION_TIMEOUT_SEC = 5;
  // Rate-limit tests pay ~1s of bucket-wait per 429 (resetSeconds clamps to 1.0 minimum), so a
  // single retry + a sustained-429 exhaustion sequence both need a more generous deadline.
  private static final int RATE_LIMIT_TIMEOUT_SEC = 15;

  private static final String FAKE_AUTHORIZATION_CODE = "fake_authorization_code";

  @BeforeEach
  void registerWireMockRoutes() {
    ccloudTestUtil = new CCloudTestUtil(wireMock, connectionStateManager);
    ccloudTestUtil.registerWireMockRoutesForCCloudOAuth(
        FAKE_AUTHORIZATION_CODE, null, null);
    // Limiter is @ApplicationScoped: clear leftover bucket state from prior tests so per-test
    // 429 sequences start from a clean slate.
    rateLimiter.reset();
  }

  @AfterEach
  void cleanUp() {
    connectionStateManager.clearAllConnectionStates();
    wireMock.removeMappings();
  }

  @Test
  void shouldInitializeTheOauthState() {
    var authContext = new CCloudOAuthContext();
    assertFalse(authContext.getOauthState().isEmpty());
  }

  @Test
  void shouldAssignUniqueOauthStates() {
    var firstContext = new CCloudOAuthContext();
    var secondContext = new CCloudOAuthContext();
    var thirdContext = new CCloudOAuthContext();

    assertNotEquals(firstContext.getOauthState(), secondContext.getOauthState());
    assertNotEquals(firstContext.getOauthState(), thirdContext.getOauthState());
    assertNotEquals(secondContext.getOauthState(), thirdContext.getOauthState());
  }

  @Test
  void createTokensFromAuthorizationCodeShouldExchangeControlAndDataPlaneTokens() throws Throwable {
    var testContext = new VertxTestContext();
    var authContext = new CCloudOAuthContext();

    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .onComplete(
            testContext.succeeding(authenticatedContext ->
                testContext.verify(() -> {
                  assertNotNull(authenticatedContext.getControlPlaneToken());
                  assertNotNull(authenticatedContext.getDataPlaneToken());
                  assertNotNull(authenticatedContext.getCurrentOrganization());
                  assertEquals(
                      new CCloud.OrganizationId("23b1185e-d874-4f61-81d6-c9c61aa8969c"),
                      authenticatedContext.getCurrentOrganization().getId()
                  );
                  assertEquals(
                      new CCloud.UserId("u-jg9zxp"),
                      authenticatedContext.getUser().getId()
                  );
                  // Error related to sign in should not be present
                  assertNull(authenticatedContext.getErrors().signIn());
                }).completeNow()));

    assertTrue(testContext.awaitCompletion(AWAIT_COMPLETION_TIMEOUT_SEC, TimeUnit.SECONDS));

    if (testContext.failed()) {
      throw testContext.causeOfFailure();
    }
  }

  @Test
  void exchangeControlPlaneTokenShouldFailIfCookieHeaderIsEmpty() throws Throwable {
    var testContext = new VertxTestContext();
    var authContext = new CCloudOAuthContext();

    wireMock.register(
        WireMock
            .post("/api/sessions")
            .willReturn(
                WireMock
                    .aResponse()
                    .withHeader("Set-Cookie", "")
                    .withStatus(201)
                    .withBody("{}")
            ));

    var request = new ExchangeControlPlaneTokenRequest("valid_id_token", null);

    authContext.exchangeControlPlaneToken(request)
        .onComplete(
            testContext.failing(failure ->
                testContext.verify(() -> {
                  assertEquals(
                      "Set-Cookie header not found in response from Confluent Cloud.",
                      failure.getMessage());
                  assertEquals(
                      "io.confluent.idesidecar.restapi.exceptions."
                          + "CCloudAuthenticationFailedException",
                      failure.getClass().getCanonicalName()
                  );
                  testContext.completeNow();
                })));

            assertTrue(testContext.awaitCompletion(AWAIT_COMPLETION_TIMEOUT_SEC, TimeUnit.SECONDS));

            if (testContext.failed()) {
                  throw testContext.causeOfFailure();
                }
  }

  @Test
  void exchangeControlPlaneTokenShouldFailIfCookieHeaderIsNotPresent() throws Throwable {
    var testContext = new VertxTestContext();
    var authContext = new CCloudOAuthContext();

    wireMock.register(
        WireMock
            .post("/api/sessions")
            .willReturn(
                WireMock
                    .aResponse()
                    .withStatus(201)
                    .withBody("{}")));

    var request = new ExchangeControlPlaneTokenRequest("valid_id_token", null);

    authContext.exchangeControlPlaneToken(request)
        .onComplete(
            testContext.failing(failure ->
                testContext.verify(() -> {
                  assertEquals(
                      "Set-Cookie header not found in response from Confluent Cloud.",
                      failure.getMessage());
                  assertEquals(
                      "io.confluent.idesidecar.restapi.exceptions."
                          + "CCloudAuthenticationFailedException",
                      failure.getClass().getCanonicalName()
                  );
                  testContext.completeNow();
                })));
        assertTrue(testContext.awaitCompletion(AWAIT_COMPLETION_TIMEOUT_SEC, TimeUnit.SECONDS));

        if (testContext.failed()) {
             throw testContext.causeOfFailure();
              }
  }

  @Test
  void createTokensFromAuthorizationCodeShouldReturnFailedFutureIfControlPlaneTokenExchangeFailed()
      throws Throwable {

    wireMock.register(
        WireMock
            .post("/api/sessions")
            .willReturn(
                WireMock
                    .aResponse()
                    .withHeader("Set-Cookie", "auth_token=" + "bad_token")
                    .withStatus(201)
                    .withBody("{\"error\":{\"code\":401,\"message\":\"Unauthorized\"}}")
            ));

    var testContext = new VertxTestContext();
    var authContext = new CCloudOAuthContext();

    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .onComplete(
            testContext.failing(failure ->
                testContext.verify(() -> {
                  assertEquals(
                      "Retrieving the control plane token failed for the following reason: "
                          + "{\"code\":401,\"message\":\"Unauthorized\"}",
                      failure.getMessage());
                  assertEquals(
                      "io.confluent.idesidecar.restapi.exceptions."
                          + "CCloudAuthenticationFailedException",
                      failure.getClass().getCanonicalName()
                  );
                  // Error related to sign in should be present
                  assertNotNull(authContext.getErrors().signIn());
                  testContext.completeNow();
                })));

    assertTrue(testContext.awaitCompletion(AWAIT_COMPLETION_TIMEOUT_SEC, TimeUnit.SECONDS));

    if (testContext.failed()) {
      throw testContext.causeOfFailure();
    }
  }

  @Test
  void createTokensFromAuthorizationCodeShouldReturnFailedFutureIfCptExchangeReturnsInvalidJson()
      throws Throwable {

    wireMock.register(
        WireMock
            .post("/api/sessions")
            .willReturn(
                WireMock
                    .aResponse()
                    .withStatus(201)
                    .withBody("invalid_json")
            ));

    var testContext = new VertxTestContext();
    var authContext = new CCloudOAuthContext();

    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .onComplete(
            testContext.failing(failure ->
                testContext.verify(() -> {
                  assertEquals(
                      "Could not parse the response from Confluent Cloud when retrieving "
                          + "the control plane token.",
                      failure.getMessage());
                  assertEquals(
                      "io.confluent.idesidecar.restapi.exceptions."
                          + "CCloudAuthenticationFailedException",
                      failure.getClass().getCanonicalName()
                  );
                  // Error related to sign in should be present
                  assertNotNull(authContext.getErrors().signIn());
                  testContext.completeNow();
                })));

    assertTrue(testContext.awaitCompletion(AWAIT_COMPLETION_TIMEOUT_SEC, TimeUnit.SECONDS));

    if (testContext.failed()) {
      throw testContext.causeOfFailure();
    }
  }

  @Test
  void createTokensFromAuthorizationCodeShouldReturnFailedFutureIfTokenExchangeReturnsInvalidJson()
      throws Throwable {

    wireMock.register(
        WireMock
            .post("/oauth/token")
            .willReturn(
                WireMock
                    .aResponse()
                    .withBody("{\"error\": \"invalid_request\", \"error_description\": \"Mock error response\"}")
                    .withStatus(201)

            ).atPriority(100));
    var testContext = new VertxTestContext();
    var authContext = new CCloudOAuthContext();

    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .onComplete(
            testContext.failing(failure ->
                testContext.verify(() -> {
                  assertEquals(
                      "Retrieving the ID token failed for the following reason: "
                          + "invalid_request - Mock error response",
                      failure.getMessage());
                  assertEquals(
                      "io.confluent.idesidecar.restapi.exceptions."
                          + "CCloudAuthenticationFailedException",
                      failure.getClass().getCanonicalName()
                  );
                  // Error related to sign in should be present
                  assertNotNull(authContext.getErrors().signIn());
                  testContext.completeNow();
                })));

    assertTrue(testContext.awaitCompletion(AWAIT_COMPLETION_TIMEOUT_SEC, TimeUnit.SECONDS));

    if (testContext.failed()) {
      throw testContext.causeOfFailure();
    }
  }

  @Test
  void createTokensFromAuthorizationCodeShouldReturnFailedFutureIfDataPlaneTokenExchangeFailed()
      throws Throwable {

    wireMock.register(
        WireMock
            .post("/api/access_tokens")
            .willReturn(
                WireMock
                    .aResponse()
                    .withStatus(201)
                    .withBody("{\"error\":{\"code\":401,\"message\":\"Unauthorized\"}}")
            ).atPriority(100));

    var testContext = new VertxTestContext();
    var authContext = new CCloudOAuthContext();

    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .onComplete(
            testContext.failing(failure ->
                testContext.verify(() -> {
                  assertEquals(
                      "Retrieving the data plane token for the account "
                          + "ssprenger+test@confluent.io failed: "
                          + "{\"code\":401,\"message\":\"Unauthorized\"}",
                      failure.getMessage());
                  assertEquals(
                      "io.confluent.idesidecar.restapi.exceptions."
                          + "CCloudAuthenticationFailedException",
                      failure.getClass().getCanonicalName()
                  );
                  // Error related to sign in should be present
                  assertNotNull(authContext.getErrors().signIn());
                  testContext.completeNow();
                })));

    assertTrue(testContext.awaitCompletion(AWAIT_COMPLETION_TIMEOUT_SEC, TimeUnit.SECONDS));

    if (testContext.failed()) {
      throw testContext.causeOfFailure();
    }
  }

  @Test
  void createTokensFromAuthorizationCodeShouldReturnFailedFutureIfDptExchangeReturnsInvalidJson()
      throws Throwable {

    wireMock.register(
        WireMock
            .post("/api/access_tokens")
            .willReturn(
                WireMock
                    .aResponse()
                    .withStatus(201)
                    .withBody("invalid_json")
            ).atPriority(100));

    var testContext = new VertxTestContext();
    var authContext = new CCloudOAuthContext();

    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .onComplete(
            testContext.failing(failure ->
                testContext.verify(() -> {
                  assertEquals(
                      "Could not parse the response from Confluent Cloud when exchanging"
                          + " the control plane token of the account ssprenger+test@confluent.io for"
                          + " the data plane token.",
                      failure.getMessage());
                  assertEquals(
                      "io.confluent.idesidecar.restapi.exceptions."
                          + "CCloudAuthenticationFailedException",
                      failure.getClass().getCanonicalName()
                  );
                  // Error related to sign in should be present
                  assertNotNull(authContext.getErrors().signIn());
                  testContext.completeNow();
                })));

    assertTrue(testContext.awaitCompletion(AWAIT_COMPLETION_TIMEOUT_SEC, TimeUnit.SECONDS));

    if (testContext.failed()) {
      throw testContext.causeOfFailure();
    }
  }

  @Test
  void shouldAttemptTokenRefreshShouldReturnFalseIfRefreshTokenIsMissing() {
    // By default, the CCloudOAuthContext does not hold any tokens
    var authContext = new CCloudOAuthContext();
    assertFalse(authContext.shouldAttemptTokenRefresh());
  }

  @Test
  void shouldAttemptTokenRefreshShouldReturnFalseIfRefreshTokenHasExpired() {
    var authContext = Mockito.spy(CCloudOAuthContext.class);

    // refresh token has already expired
    Mockito.when(authContext.expiresAt())
        .thenReturn(Optional.of(Instant.now().minusSeconds(5)));
    Mockito.when(authContext.getEndOfLifetime())
        .thenReturn(Instant.now().minusSeconds(5));

    assertFalse(authContext.shouldAttemptTokenRefresh());
  }

  @Test
  void shouldAttemptTokenRefreshShouldReturnFalseIfNonTransientErrorHasBeenExperienced() {
    var authContext = Mockito.spy(CCloudOAuthContext.class);

    // tokens have not yet expired
    Mockito.when(authContext.expiresAt())
        .thenReturn(Optional.of(Instant.now().plusSeconds(5)));
    Mockito.when(authContext.getEndOfLifetime())
        .thenReturn(Instant.now().plusSeconds(5));

    // connection has experienced non transient error
    Mockito.when(authContext.hasNonTransientError()).thenReturn(true);

    assertFalse(authContext.shouldAttemptTokenRefresh());
  }

  @Test
  void hasReachedEndOfLifetimeShouldReturnTrueIfEndOfLifetimeIsReached() {
    var authContext = Mockito.spy(CCloudOAuthContext.class);
    var endOfLifetime = Instant.now().minusSeconds(1);

    Mockito.when(authContext.getEndOfLifetime()).thenReturn(endOfLifetime);

    assertTrue(authContext.hasReachedEndOfLifetime());
  }

  @Test
  void hasReachedEndOfLifetimeShouldReturnFalseIfEndOfLifetimeIsNotReached() {
    var authContext = Mockito.spy(CCloudOAuthContext.class);
    var endOfLifetime = Instant.now().plusSeconds(60);

    Mockito.when(authContext.getEndOfLifetime()).thenReturn(endOfLifetime);

    assertFalse(authContext.hasReachedEndOfLifetime());
  }

  @Test
  void hasReachedEndOfLifetimeShouldReturnFalseIfEndOfLifetimeIsNull() {
    var authContext = Mockito.spy(CCloudOAuthContext.class);

    Mockito.when(authContext.getEndOfLifetime()).thenReturn(null);

    assertFalse(authContext.hasReachedEndOfLifetime());
  }

  @Test
  // TODO: Figure out why this consistently fails on Windows
  @DisabledIfSystemProperty(named = "os.name", matches = ".*Windows.*")
  void shouldAttemptTokenRefreshShouldReturnTrueForConnectionsEligibleForATokenRefreshAttempt() {
    var authContext = Mockito.spy(CCloudOAuthContext.class);

    // tokens have not yet expired
    Mockito.when(authContext.expiresAt())
        .thenReturn(Optional.of(Instant.now().plusSeconds(5)));
    Mockito.when(authContext.getEndOfLifetime())
        .thenReturn(Instant.now().plusSeconds(5));

    // has not experienced too many token refresh attempts
    Mockito.when(authContext.getFailedTokenRefreshAttempts())
        .thenReturn(0);

    assertTrue(authContext.shouldAttemptTokenRefresh());
  }

  @Test
  void checkAuthenticationStatusShouldReturnTrueIfTheControlPlaneTokenIsValid() throws Throwable {
    var testContext = new VertxTestContext();
    var authContext = new CCloudOAuthContext();

    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .compose(AuthContext::checkAuthenticationStatus)
        .onComplete(
            testContext.succeeding(isAuthenticated ->
                testContext.verify(() -> {
                  assertTrue(isAuthenticated);
                  // Error related to auth status check should not be present
                  assertNull(authContext.getErrors().authStatusCheck());
                  testContext.completeNow();
                })));

    assertTrue(testContext.awaitCompletion(AWAIT_COMPLETION_TIMEOUT_SEC, TimeUnit.SECONDS));

    if (testContext.failed()) {
      throw testContext.causeOfFailure();
    }
  }

  @Test
  void checkAuthenticationStatusShouldReturnFalseIfCCloudReturnsAnError() throws Throwable {
    var testContext = new VertxTestContext();

    wireMock.register(
        WireMock.get("/api/check_jwt")
            .willReturn(
                WireMock.aResponse().withStatus(200)
                    .withBody("{\"error\":{\"code\":401,\"message\":\"Unauthorized\"}}"))
            .atPriority(50)
    );

    var authContext = new CCloudOAuthContext();

    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .compose(AuthContext::checkAuthenticationStatus)
        .onComplete(
            testContext.succeeding(isAuthenticated ->
                testContext.verify(() -> {
                  assertFalse(isAuthenticated);
                  // Error related to auth status check should not be present
                  assertNull(authContext.getErrors().authStatusCheck());
                  testContext.completeNow();
                })));

    assertTrue(testContext.awaitCompletion(AWAIT_COMPLETION_TIMEOUT_SEC, TimeUnit.SECONDS));

    if (testContext.failed()) {
      throw testContext.causeOfFailure();
    }
  }

  @Test
  void checkAuthenticationStatusShouldLogARunOfRejectionsOnceAndTheRecovery() throws Exception {
    var rejected = wireMock.register(
        WireMock.get("/api/check_jwt")
            .willReturn(
                WireMock.aResponse().withStatus(200)
                    .withBody("{\"error\":{\"code\":401,\"message\":\"token is expired\"}}"))
            .atPriority(50)
    );
    var logs = LogCapture.of(CCloudOAuthContext.class);
    var authContext = new CCloudOAuthContext();
    await(authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null));

    try (logs) {
      for (int i = 0; i < 3; i++) {
        assertFalse(await(authContext.checkAuthenticationStatus()));
      }
      wireMock.removeStubMapping(rejected);
      assertTrue(await(authContext.checkAuthenticationStatus()));
    }

    assertEquals(1, logged(logs, Level.SEVERE, "token is expired"));
    assertEquals(1, logged(logs, Level.INFO, "accepted"));
  }

  @Test
  void checkAuthenticationStatusShouldLogTheRecoveryAfterARefresh() throws Exception {
    var rejected = wireMock.register(
        WireMock.get("/api/check_jwt")
            .willReturn(
                WireMock.aResponse().withStatus(200)
                    .withBody("{\"error\":{\"code\":401,\"message\":\"token is expired\"}}"))
            .atPriority(50)
    );
    var logs = LogCapture.of(CCloudOAuthContext.class);
    var authContext = new CCloudOAuthContext();

    try (logs) {
      await(authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null));
      await(authContext.checkAuthenticationStatus());
      await(authContext.checkAuthenticationStatus());
      var refreshed = ccloudTestUtil.expectRefreshTokenExchangeRequest(
          authContext.getRefreshToken().token()
      );
      var controlPlane = ccloudTestUtil.expectControlPlaneAndDataPlaneTokenExchangeRequest(
          refreshed.id_token(), null, null
      );
      ccloudTestUtil.expectCheckJwtRequest(controlPlane.token());
      await(authContext.refresh(null));
      wireMock.removeStubMapping(rejected);
      await(authContext.checkAuthenticationStatus());
    }

    // a refresh doesn't end the run; the next accepted check does
    assertEquals(1, logged(logs, Level.SEVERE, "token is expired"));
    assertEquals(1, logged(logs, Level.INFO, "accepted this connection's session again"));
  }

  @Test
  void checkAuthenticationStatusShouldIgnoreARejectionOfATokenReplacedMidCheck() throws Exception {
    wireMock.register(
        WireMock.get("/api/check_jwt")
            .willReturn(
                WireMock.aResponse().withStatus(200)
                    .withFixedDelay(500)
                    .withBody("{\"error\":{\"code\":401,\"message\":\"token is expired\"}}"))
            .atPriority(50)
    );
    var logs = LogCapture.of(CCloudOAuthContext.class);
    var authContext = new CCloudOAuthContext();

    try (logs) {
      await(authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null));
      var check = authContext.checkAuthenticationStatus();
      // signing in again replaces the token the check sent before its answer arrives
      await(authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null));
      check.toCompletionStage().toCompletableFuture()
          .handle((ignored, failure) -> null)
          .get(5, TimeUnit.SECONDS);

      // not a rejection of the new session, so not an expired one
      assertTrue(check.failed(), "the check returned " + check.result());
      assertInstanceOf(SessionCheckSupersededException.class, check.cause());
    }

    assertEquals(0, logged(logs, Level.SEVERE, "token is expired"));
  }

  @Test
  void checkAuthenticationStatusShouldIgnoreAFailureForATokenReplacedMidCheck() throws Exception {
    // an answer that can't be read, for a token signing in again replaces before it arrives
    wireMock.register(
        WireMock.get("/api/check_jwt")
            .willReturn(
                WireMock.aResponse().withStatus(200)
                    .withFixedDelay(500)
                    .withBody("not json"))
            .atPriority(50)
    );
    var authContext = new CCloudOAuthContext();
    await(authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null));

    var check = authContext.checkAuthenticationStatus();
    await(authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null));
    check.toCompletionStage().toCompletableFuture()
        .handle((ignored, failure) -> null)
        .get(5, TimeUnit.SECONDS);

    assertInstanceOf(SessionCheckSupersededException.class, check.cause());
    assertNull(authContext.getErrors().authStatusCheck(), "recorded on the new session");
  }

  @Test
  void checkAuthenticationStatusShouldLogTheFirstRejectionAfterSigningInAgain() throws Exception {
    wireMock.register(
        WireMock.get("/api/check_jwt")
            .willReturn(
                WireMock.aResponse().withStatus(200)
                    .withBody("{\"error\":{\"code\":401,\"message\":\"token is expired\"}}"))
            .atPriority(50)
    );
    var logs = LogCapture.of(CCloudOAuthContext.class);
    var authContext = new CCloudOAuthContext();

    try (logs) {
      await(authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null));
      await(authContext.checkAuthenticationStatus());
      await(authContext.checkAuthenticationStatus());
      await(authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null));
      await(authContext.checkAuthenticationStatus());
    }

    // one for each session
    assertEquals(2, logged(logs, Level.SEVERE, "token is expired"));
  }

  @Test
  void checkAuthenticationStatusShouldReturnFalseIfTheControlPlaneTokenIsAbsent() throws Throwable {
    var testContext = new VertxTestContext();
    var authContext = new CCloudOAuthContext();

    authContext.checkAuthenticationStatus()
        .onComplete(
            testContext.failing(failure ->
                testContext.verify(() -> {
                  assertEquals(
                      "Cannot verify authentication status because no control plane token is "
                          + "available. It's likely that this connection has not yet completed the "
                          + "authentication with CCloud.",
                      failure.getMessage());
                  assertEquals(
                      "io.confluent.idesidecar.restapi.exceptions."
                          + "CCloudAuthenticationFailedException",
                      failure.getClass().getCanonicalName()
                  );
                  // Error related to auth status check should be present
                  assertNotNull(authContext.getErrors().authStatusCheck());
                }).completeNow()));

    assertTrue(testContext.awaitCompletion(AWAIT_COMPLETION_TIMEOUT_SEC, TimeUnit.SECONDS));

    if (testContext.failed()) {
      throw testContext.causeOfFailure();
    }
  }

  @Test
  void checkAuthenticationStatusShouldNotReportA500AsTransient() throws Throwable {
    // a lasting 500 can mean the session is gone; only gateway and availability errors are
    // transient, as for resource fetches
    var testContext = new VertxTestContext();
    var authContext = new CCloudOAuthContext();
    wireMock.register(
        WireMock.get("/api/check_jwt")
            .willReturn(WireMock.aResponse().withStatus(500).withBody("<html>oops</html>"))
            .atPriority(50)
    );

    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .compose(AuthContext::checkAuthenticationStatus)
        .onComplete(
            testContext.failing(failure ->
                testContext.verify(() -> {
                  assertFalse(failure instanceof TransientServerErrorException, failure.toString());
                  testContext.completeNow();
                })));

    assertTrue(testContext.awaitCompletion(AWAIT_COMPLETION_TIMEOUT_SEC, TimeUnit.SECONDS));
    if (testContext.failed()) {
      throw testContext.causeOfFailure();
    }
  }

  @Test
  void checkAuthenticationStatusShouldReportAServerErrorAsTransient() throws Throwable {
    var testContext = new VertxTestContext();
    var authContext = new CCloudOAuthContext();
    wireMock.register(
        WireMock.get("/api/check_jwt")
            .willReturn(WireMock.aResponse().withStatus(503).withBody("<html>busy</html>"))
            .atPriority(50)
    );

    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .compose(AuthContext::checkAuthenticationStatus)
        .onComplete(
            testContext.failing(failure ->
                testContext.verify(() -> {
                  var serverError = assertInstanceOf(TransientServerErrorException.class, failure);
                  assertEquals(503, serverError.getStatus());
                  // the readable reason, not the status line, is what the extension shows
                  assertEquals(
                      "Confluent Cloud answered HTTP 503 when verifying the authentication status "
                          + "of this connection.",
                      authContext.getErrors().authStatusCheck().message());
                  testContext.completeNow();
                })));

    assertTrue(testContext.awaitCompletion(AWAIT_COMPLETION_TIMEOUT_SEC, TimeUnit.SECONDS));
    if (testContext.failed()) {
      throw testContext.causeOfFailure();
    }
  }

  @Test
  void checkAuthenticationStatusShouldFailClearlyIfCCloudLeavesOutTheErrorField()
      throws Throwable {
    var testContext = new VertxTestContext();
    var authContext = new CCloudOAuthContext();
    wireMock.register(
        WireMock.get("/api/check_jwt")
            .willReturn(WireMock.aResponse().withStatus(200).withBody("{}"))
            .atPriority(50)
    );

    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .compose(AuthContext::checkAuthenticationStatus)
        .onComplete(
            testContext.failing(failure ->
                testContext.verify(() -> {
                  assertInstanceOf(CCloudAuthenticationFailedException.class, failure);
                  assertNotNull(authContext.getErrors().authStatusCheck());
                  testContext.completeNow();
                })));

    assertTrue(testContext.awaitCompletion(AWAIT_COMPLETION_TIMEOUT_SEC, TimeUnit.SECONDS));
    if (testContext.failed()) {
      throw testContext.causeOfFailure();
    }
  }

  @Test
  void checkAuthenticationStatusShouldNotRecordTheErrorOfATokenTheContextNoLongerHolds()
      throws Throwable {
    var authContext = new CCloudOAuthContext();
    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    wireMock.register(
        WireMock.get("/api/check_jwt")
            .willReturn(WireMock.aResponse().withStatus(200).withBody("{}"))
            .atPriority(50)
    );

    awaitFailure(authContext.checkAuthenticationStatus(
        new Token("replaced-token", Instant.now().plusSeconds(300))));

    assertNull(authContext.getErrors().authStatusCheck());
  }

  @Test
  void checkAuthenticationStatusShouldReturnFailedFutureIfCCloudReturnsInvalidJson()
      throws Throwable {
    var testContext = new VertxTestContext();
    var authContext = new CCloudOAuthContext();

    // Override wiremock for /api/check_jwt to return invalid JSON
    wireMock.register(
        WireMock.get("/api/check_jwt")
            .willReturn(
                WireMock.aResponse().withStatus(200)
                    .withBody("invalid JSON"))
            .atPriority(50)
    );

    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .compose(AuthContext::checkAuthenticationStatus)
        .onComplete(
            testContext.failing(failure ->
                testContext.verify(() -> {
                  assertEquals(
                      "Could not parse the response from Confluent Cloud when verifying the "
                          + "authentication status of this connection.",
                      failure.getMessage());
                  assertEquals(
                      "io.confluent.idesidecar.restapi.exceptions."
                          + "CCloudAuthenticationFailedException",
                      failure.getClass().getCanonicalName()
                  );
                  assertEquals(
                      "com.fasterxml.jackson.core.JsonParseException",
                      failure.getCause().getClass().getCanonicalName());
                  // Error related to auth status check should be present
                  assertNotNull(authContext.getErrors().authStatusCheck());
                  testContext.completeNow();
                })));

    assertTrue(testContext.awaitCompletion(AWAIT_COMPLETION_TIMEOUT_SEC, TimeUnit.SECONDS));

    if (testContext.failed()) {
      throw testContext.causeOfFailure();
    }
  }

  @Test
  void expiresAtShouldReturnTheEarliestExpirationTime() throws Throwable {
    var testContext = new VertxTestContext();
    var authContext = new CCloudOAuthContext();

    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .onComplete(
            testContext.succeeding(authenticatedAuthContext ->
                testContext.verify(() -> {
                  // we know that the control plane token expires first
                  assertEquals(
                      authenticatedAuthContext.getControlPlaneToken().expiresAt(),
                      authenticatedAuthContext.expiresAt().orElseThrow());
                  testContext.completeNow();
                })));

    assertTrue(testContext.awaitCompletion(AWAIT_COMPLETION_TIMEOUT_SEC, TimeUnit.SECONDS));

    if (testContext.failed()) {
      throw testContext.causeOfFailure();
    }
  }

  @Test
  void expiresAtShouldReturnEmptyOptionalIfAllTokensAreMissing() {
    var authContext = new CCloudOAuthContext();

    assertTrue(authContext.expiresAt().isEmpty());
  }

  @Test
  void refreshShouldPerformTheTokenExchangeWithARefreshToken() throws Throwable {
    var testContext = new VertxTestContext();
    var authContext = new CCloudOAuthContext();

    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .onComplete(
            testContext.succeeding(authenticatedAuthContext ->
                testContext.verify(() -> {
                  // TODO
                  authenticatedAuthContext.refresh(null);
                  // Error related to token refresh should not be present
                  assertNull(authenticatedAuthContext.getErrors().tokenRefresh());
                  testContext.completeNow();
                })));

    assertTrue(testContext.awaitCompletion(AWAIT_COMPLETION_TIMEOUT_SEC, TimeUnit.SECONDS));

    if (testContext.failed()) {
      throw testContext.causeOfFailure();
    }
  }

  @Test
  void refreshBackoffShouldGrowByOnePointSixUpToTheCap() {
    var waits = IntStream.rangeClosed(1, 9)
        .mapToObj(attempt -> CCloudOAuthContext.refreshBackoff(attempt, 0.0).toMillis())
        .toList();

    assertEquals(
        // application.yml's retry settings: 5s, x1.6 per failure, capped at 60s from the 7th wait
        List.of(5_000L, 8_000L, 12_800L, 20_480L, 32_768L, 52_429L, 60_000L, 60_000L, 60_000L),
        waits
    );
  }

  @Test
  void refreshBackoffShouldAddUpToTwentyPercentJitter() {
    // random 1.0 adds the whole 0.2 jitter factor: 5s -> 6s, and the 60s cap -> 72s
    assertEquals(6_000L, CCloudOAuthContext.refreshBackoff(1, 1.0).toMillis());
    assertEquals(72_000L, CCloudOAuthContext.refreshBackoff(9, 1.0).toMillis());
  }

  @Test
  void refreshFailuresShouldTrackTheFirstFailureAndTheNextAttempt() {
    var first = Instant.parse("2026-11-06T12:00:00Z");
    var second = first.plusSeconds(10);

    var failures = CCloudOAuthContext.RefreshFailures.NONE
        .after(first, first, 0.0)
        .after(second, second, 0.0);

    assertEquals(2, failures.attempts());
    assertEquals(first, failures.firstFailedAt());
    // the 2nd failure's wait is 5s x 1.6, with no jitter
    assertEquals(second.plusSeconds(8), failures.nextAttemptAt());
  }

  @Test
  void refreshFailureShouldStayTransientUntilTheLimitOrBudgetRunsOut() {
    var now = Instant.parse("2026-11-06T12:00:00Z");
    var error = new RuntimeException("Service Unavailable");

    var limit = CCloudOAuthConfig.MAX_TOKEN_REFRESH_ATTEMPTS;
    assertTrue(CCloudOAuthContext.isTransientRefreshFailure(failures(limit - 1, now), error, now));
    assertFalse(CCloudOAuthContext.isTransientRefreshFailure(failures(limit, now), error, now));
    assertFalse(CCloudOAuthContext.isTransientRefreshFailure(
        // 2 attempts is under the limit, so only the budget makes this one final
        failures(2, now.minus(CCloudOAuthConfig.TOKEN_REFRESH_FAILURE_BUDGET)), error, now
    ));
    assertTrue(CCloudOAuthContext.isTransientRefreshFailure(
        failures(1, now), new RuntimeException(), now
    ));
  }

  @Test
  void refreshFailureShouldBeNonTransientForAnInvalidRefreshToken() {
    var now = Instant.parse("2026-11-06T12:00:00Z");

    assertFalse(CCloudOAuthContext.isTransientRefreshFailure(
        failures(1, now),
        new RuntimeException("invalid_grant - Unknown or invalid refresh token."),
        now
    ));
  }

  @Test
  void refreshFailureShouldBeTransientForAFailureWithNoMessage() {
    var now = Instant.parse("2026-11-06T12:00:00Z");

    assertTrue(CCloudOAuthContext.isTransientRefreshFailure(
        failures(1, now), new RuntimeException((String) null), now
    ));
  }

  @Test
  void refreshFailureMessageShouldSayWhyItGaveUp() {
    var firstFailedAt = Instant.parse("2026-11-06T12:00:00Z");
    var now = firstFailedAt.plus(Duration.ofMinutes(6));

    var message = CCloudOAuthContext.refreshFailureMessage(
        failures(CCloudOAuthConfig.MAX_TOKEN_REFRESH_ATTEMPTS, firstFailedAt),
        new RuntimeException("The timeout of 20000ms ran out"),
        now
    );

    assertEquals(
        // 10 is application.yml's max-refresh-attempts
        "Gave up refreshing the Confluent Cloud tokens after 10 failed attempts over 6m; "
            + "sign in again. Last error: The timeout of 20000ms ran out",
        message
    );
  }

  @Test
  void refreshFailureMessageShouldLeaveOutTheTimeForAnImmediateRejection() {
    var now = Instant.parse("2026-11-06T12:00:00Z");

    var message = CCloudOAuthContext.refreshFailureMessage(
        failures(1, now),
        new RuntimeException("invalid_grant - Unknown or invalid refresh token."),
        now
    );

    assertEquals(
        "Gave up refreshing the Confluent Cloud tokens after 1 failed attempt; sign in again. "
            + "Last error: invalid_grant - Unknown or invalid refresh token.",
        message
    );
  }

  @Test
  void refreshFailureMessageShouldPassOnAFailureThatWillBeRetried() {
    var now = Instant.parse("2026-11-06T12:00:00Z");

    var message = CCloudOAuthContext.refreshFailureMessage(
        failures(1, now), new RuntimeException("Connection refused"), now
    );

    assertEquals("Connection refused", message);
  }

  @Test
  void refreshTokenShouldExpireAtTheEndOfTheSessionLifetime() throws Throwable {
    var authContext = new CCloudOAuthContext();

    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);

    assertEquals(authContext.getEndOfLifetime(), authContext.getRefreshToken().expiresAt());
  }

  @Test
  void shouldNotAttemptTokenRefreshWhileBackingOff() throws Throwable {
    var authContext = Mockito.spy(new CCloudOAuthContext());
    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    // just before the tokens expire, so a refresh is due
    var failedAt = authContext.expiresAt().orElseThrow().minusSeconds(1);
    Mockito.doReturn(failedAt).when(authContext).now();
    failTokenExchanges();

    awaitFailure(authContext.refresh(null));

    var nextAttempt = authContext.getNextTokenRefreshAttemptAt().orElseThrow();
    // the first wait is at least the 5s initial backoff; 4s leaves slack for the clock reads
    assertTrue(nextAttempt.isAfter(failedAt.plusSeconds(4)), "next attempt " + nextAttempt);
    assertFalse(authContext.shouldAttemptTokenRefresh());
    Mockito.doReturn(nextAttempt).when(authContext).now();
    assertTrue(authContext.shouldAttemptTokenRefresh());
  }

  @Test
  void connectionShouldFailOnceRefreshFailuresOutlastTheBudgetUntilTheNextSignIn()
      throws Throwable {
    var authContext = Mockito.spy(new CCloudOAuthContext());
    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    var firstFailure = Instant.now();
    failTokenExchanges();
    // refreshes a few minutes apart, so each continues the run of failures
    for (var minutes : List.of(0, 4, 8)) {
      Mockito.doReturn(firstFailure.plus(Duration.ofMinutes(minutes))).when(authContext).now();
      awaitFailure(authContext.refresh(null));
    }
    assertFalse(authContext.hasNonTransientError());

    Mockito.doReturn(
        firstFailure.plus(CCloudOAuthConfig.TOKEN_REFRESH_FAILURE_BUDGET).plusSeconds(1)
    ).when(authContext).now();
    awaitFailure(authContext.refresh(null));

    assertTrue(authContext.hasNonTransientError());
    assertFalse(authContext.shouldAttemptTokenRefresh());
    wireMock.removeMappings();
    ccloudTestUtil.registerWireMockRoutesForCCloudOAuth(FAKE_AUTHORIZATION_CODE, null, null);
    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    assertFalse(authContext.hasNonTransientError());
  }

  @Test
  void refreshFailuresShouldCountTheBudgetFromWhenTheFirstFailingRefreshStarted()
      throws Throwable {
    var authContext = Mockito.spy(new CCloudOAuthContext());
    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    var clock = new AtomicReference<Instant>();
    Mockito.doAnswer(invocation -> clock.get()).when(authContext).now();
    failTokenExchangesSlowly();
    var start = Instant.now();

    // the third failure lands 650s after the first refresh started, but only 560s after the
    // first failure landed
    failRefreshBetween(authContext, clock, start, start.plusSeconds(90));
    failRefreshBetween(authContext, clock, start.plusSeconds(100), start.plusSeconds(190));
    failRefreshBetween(authContext, clock, start.plusSeconds(450), start.plusSeconds(650));

    assertTrue(authContext.hasNonTransientError());
    assertThat(
        authContext.getErrors().tokenRefresh().message(), containsString("over 10m 50s")
    );
  }

  @Test
  void aRefreshLongAfterItWasDueShouldStartANewRunOfFailures() throws Throwable {
    var authContext = Mockito.spy(new CCloudOAuthContext());
    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    var clock = new AtomicReference<Instant>();
    Mockito.doAnswer(invocation -> clock.get()).when(authContext).now();
    failTokenExchangesSlowly();
    var start = Instant.now();
    var woke = start.plus(Duration.ofMinutes(40));

    // a refresh fails as the laptop goes to sleep, and the first one after it wakes 40 minutes
    // later fails too
    failRefreshBetween(authContext, clock, start, start.plusSeconds(1));
    failRefreshBetween(authContext, clock, woke, woke.plusSeconds(1));

    assertFalse(authContext.hasNonTransientError());
    assertEquals(1, authContext.getFailedTokenRefreshAttempts());
  }

  @Test
  void aRefreshThatSleptThroughItsRequestShouldStartANewRunOfFailures() throws Throwable {
    var authContext = Mockito.spy(new CCloudOAuthContext());
    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    var clock = new AtomicReference<Instant>();
    Mockito.doAnswer(invocation -> clock.get()).when(authContext).now();
    failTokenExchangesSlowly();
    var start = Instant.now();

    // the laptop sleeps for 40 minutes while the first refresh is waiting on CCloud
    failRefreshBetween(authContext, clock, start, start.plus(Duration.ofMinutes(40)));

    assertFalse(authContext.hasNonTransientError());
    assertEquals(1, authContext.getFailedTokenRefreshAttempts());
  }

  @Test
  void refreshShouldNotCountAFailureFromBeforeANewSignIn() throws Throwable {
    var authContext = new CCloudOAuthContext();
    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    // the refresh stalls, and CCloud rejects its refresh token once the user has signed in again
    wireMock.register(
        WireMock.post("/oauth/token")
            .withRequestBody(WireMock.containing("grant_type=refresh_token"))
            .atPriority(1)
            .willReturn(WireMock.aResponse()
                .withFixedDelay(2_000)
                .withStatus(400)
                .withBody("{\"error\":\"invalid_grant\","
                    + "\"error_description\":\"Unknown or invalid refresh token.\"}"))
    );
    var staleRefresh = authContext.refresh(null);

    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    awaitFailure(staleRefresh);

    assertEquals(0, authContext.getFailedTokenRefreshAttempts());
    assertFalse(authContext.hasNonTransientError());
    assertNull(authContext.getErrors().tokenRefresh());
  }

  @Test
  void refreshShouldNameTheHttpStatusOfAFailedTokenAnswer() throws Throwable {
    var authContext = new CCloudOAuthContext();
    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    // a 503 whose JSON body has no error field and no tokens
    failTokenExchanges();

    awaitFailure(authContext.refresh(null));

    assertEquals(
        "Confluent Cloud answered HTTP 503 when retrieving the ID token.",
        authContext.getErrors().tokenRefresh().message()
    );
  }

  @Test
  void refreshShouldNameTheHttpStatusOfABodylessTokenAnswer() throws Throwable {
    var authContext = new CCloudOAuthContext();
    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    wireMock.register(
        WireMock.post("/oauth/token")
            .atPriority(1)
            .willReturn(WireMock.aResponse().withStatus(502))
    );

    awaitFailure(authContext.refresh(null));

    assertEquals(
        "Confluent Cloud answered HTTP 502 when retrieving the ID token.",
        authContext.getErrors().tokenRefresh().message()
    );
  }

  @Test
  void signInShouldResetFailedTokenRefreshAttempts() throws Throwable {
    var authContext = new CCloudOAuthContext();
    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    failTokenExchanges();
    awaitFailure(authContext.refresh(null));
    assertEquals(1, authContext.getFailedTokenRefreshAttempts());
    wireMock.removeMappings();
    ccloudTestUtil.registerWireMockRoutesForCCloudOAuth(FAKE_AUTHORIZATION_CODE, null, null);

    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);

    assertEquals(0, authContext.getFailedTokenRefreshAttempts());
    assertTrue(authContext.getNextTokenRefreshAttemptAt().isEmpty());
  }

  @Test
  void refreshShouldKeepTheRefreshTokenWhenTheExchangeAnswersWithoutTokens() throws Throwable {
    var authContext = new CCloudOAuthContext();
    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    var refreshToken = authContext.getRefreshToken().token();
    // a 503 whose JSON body has no error field and no tokens
    failTokenExchanges();

    awaitFailure(authContext.refresh(null));

    assertEquals(refreshToken, authContext.getRefreshToken().token());
    assertEquals(1, authContext.getFailedTokenRefreshAttempts());
  }

  @Test
  void refreshShouldKeepARotatedRefreshTokenWhenTheAnswerHasNoIdToken() throws Throwable {
    var authContext = new CCloudOAuthContext();
    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    wireMock.register(
        WireMock.post("/oauth/token")
            .atPriority(1)
            .willReturn(WireMock.aResponse().withStatus(201)
                .withBody("{\"refresh_token\":\"rotated-refresh-token\"}"))
    );

    awaitFailure(authContext.refresh(null));

    // CCloud rotates refresh tokens, so the old one may already be invalid; keep the new one
    assertEquals("rotated-refresh-token", authContext.getRefreshToken().token());
  }

  @Test
  void tokenLifetimeShouldComeFromTheJwtsIssuedAtAndExpiry() {
    var now = Instant.parse("2026-11-06T12:00:00Z");

    // both claims are long past, so only exp - iat (not exp - now) can give 900s
    var token = jwt("{\"iat\":1000,\"exp\":1900}");

    var lifetime = CCloudOAuthContext.tokenLifetime(token, "test", now);

    assertEquals(Duration.ofSeconds(900), lifetime);
  }

  @Test
  void tokenLifetimeShouldUseExpiryAloneWhenThereIsNoIssuedAt() {
    var now = Instant.parse("2026-11-06T12:00:00Z");
    var exp = now.plusSeconds(300).getEpochSecond();

    var token = jwt("{\"exp\":%d}".formatted(exp));

    var lifetime = CCloudOAuthContext.tokenLifetime(token, "test", now);

    assertEquals(Duration.ofSeconds(300), lifetime);
  }

  @Test
  void tokenLifetimeShouldFallBackToTheConfiguredLifetimeWithoutAnExpiry() {
    var now = Instant.parse("2026-11-06T12:00:00Z");
    var fallback = CCloudOAuthConfig.CCLOUD_CONTROL_PLANE_TOKEN_LIFE_TIME_SEC;

    assertEquals(fallback, CCloudOAuthContext.tokenLifetime(jwt("{\"sub\":\"u\"}"), "test", now));
    assertEquals(fallback, CCloudOAuthContext.tokenLifetime("not-a-jwt", "test", now));
    var expiredBeforeIssued = jwt("{\"iat\":2000,\"exp\":1000}");
    assertEquals(fallback, CCloudOAuthContext.tokenLifetime(expiredBeforeIssued, "test", now));
  }

  @Test
  void tokenLifetimeShouldFallBackWhenTheClaimsAreOutOfRange() {
    var now = Instant.parse("2026-11-06T12:00:00Z");
    var fallback = CCloudOAuthConfig.CCLOUD_CONTROL_PLANE_TOKEN_LIFE_TIME_SEC;
    var expiryPastAnyInstant = jwt("{\"exp\":9223372036854775807}");
    // iat is Long.MAX_VALUE and exp is Long.MIN_VALUE + 100, so exp - iat wraps around to 101s
    var lifetimeThatOverflows = jwt("{\"iat\":9223372036854775807,\"exp\":-9223372036854775708}");

    var withoutIssuedAt = CCloudOAuthContext.tokenLifetime(expiryPastAnyInstant, "test", now);
    var withIssuedAt = CCloudOAuthContext.tokenLifetime(lifetimeThatOverflows, "test", now);

    assertEquals(fallback, withoutIssuedAt);
    assertEquals(fallback, withIssuedAt);
  }

  @Test
  void refreshShouldBeDueBetween70And90PercentOfTheShortestLifetime() {
    var now = Instant.parse("2026-11-06T12:00:00Z");
    var lifetime = Duration.ofSeconds(300);

    assertEquals(now.plusSeconds(210), CCloudOAuthContext.refreshDueAt(now, lifetime, 0.0));
    assertEquals(now.plusSeconds(270), CCloudOAuthContext.refreshDueAt(now, lifetime, 1.0));
  }

  @Test
  void signInShouldScheduleTheRefreshFromTheShorterTokenLifetime() throws Throwable {
    // a 300s control-plane token and a 900s data-plane token
    serveSignInTokens(jwt("{\"iat\":1000,\"exp\":1300}"), jwt("{\"iat\":1000,\"exp\":1900}"));
    var authContext = Mockito.spy(new CCloudOAuthContext());
    var signedInAt = Instant.now();
    Mockito.doReturn(signedInAt).when(authContext).now();

    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);

    // due between 70% and 90% of 300s, so between 210s and 270s after sign-in
    Mockito.doReturn(signedInAt.plusSeconds(209)).when(authContext).now();
    assertFalse(authContext.shouldAttemptTokenRefresh());
    Mockito.doReturn(signedInAt.plusSeconds(271)).when(authContext).now();
    assertTrue(authContext.shouldAttemptTokenRefresh());
  }

  @Test
  void refreshShouldBeSingleFlight() throws Throwable {
    var authContext = Mockito.spy(new CCloudOAuthContext());
    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    // past the refresh point, so only the running refresh can stop a scheduled one
    Mockito.doReturn(authContext.expiresAt().orElseThrow().minusSeconds(1))
        .when(authContext).now();
    assertTrue(authContext.shouldAttemptTokenRefresh());
    delayRefreshTokenExchanges(CCloudTestUtil.AccessToken.newToken());
    wireMock.resetRequests();

    var first = authContext.refresh(null);
    var second = authContext.refresh(null);
    var third = authContext.refreshIgnoreFailures(null);

    assertTrue(authContext.isRefreshInFlight());
    assertFalse(authContext.shouldAttemptTokenRefresh());
    // only the number of token exchanges matters here, not whether the refresh succeeds
    awaitCompletion(first);
    awaitCompletion(second);
    awaitCompletion(third);
    assertFalse(authContext.isRefreshInFlight());
    wireMock.verifyThat(
        1,
        WireMock.postRequestedFor(WireMock.urlEqualTo("/oauth/token"))
            .withRequestBody(WireMock.containing("refresh_token="))
    );
  }

  @Test
  void refreshForAnotherOrganizationShouldWaitAndUseTheRotatedRefreshToken() throws Throwable {
    var authContext = new CCloudOAuthContext();
    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    var rotated = CCloudTestUtil.AccessToken.newToken();
    delayRefreshTokenExchanges(rotated);
    wireMock.resetRequests();

    var first = authContext.refresh(null);
    var second = authContext.refreshIgnoreFailures("org-2");

    awaitCompletion(first);
    awaitCompletion(second);
    var exchanges = wireMock.find(
        WireMock.postRequestedFor(WireMock.urlEqualTo("/oauth/token"))
            .withRequestBody(WireMock.containing("refresh_token="))
    );
    assertEquals(2, exchanges.size());
    assertTrue(
        exchanges.get(1).getBodyAsString().contains("refresh_token=" + rotated.refresh_token()),
        exchanges.get(1).getBodyAsString()
    );
  }

  @Test
  void refreshThatOutlastsItsDeadlineShouldFailAndFreeTheSlot() throws Throwable {
    var authContext = signedInWithShortRefreshDeadline();
    delayRefreshTokenExchanges(CCloudTestUtil.AccessToken.newToken());
    var started = System.nanoTime();

    awaitFailure(authContext.refresh(null));

    var elapsed = Duration.ofNanos(System.nanoTime() - started);
    // the deadline is 200ms and the exchange answers after 1s, so the deadline ended it
    assertTrue(elapsed.toMillis() < 900, "waited for the slow exchange: " + elapsed);
    assertEquals(1, authContext.getFailedTokenRefreshAttempts());
    // the exchange has its own timer, so it can end just after the caller's deadline
    Awaitility.await().atMost(Duration.ofSeconds(5))
        .until(() -> !authContext.isRefreshInFlight());
  }

  @Test
  void refreshThatSucceedsAfterItsDeadlineShouldKeepTheNewTokens() throws Throwable {
    var authContext = signedInWithShortRefreshDeadline();
    var rotated = ccloudTestUtil.expectRefreshTokenExchangeRequest(
        authContext.getRefreshToken().token()
    );
    // the control plane token arrives after the deadline
    serveSignInTokens("control-plane-token", "data-plane-token", 1_000);

    awaitFailure(authContext.refresh(null));

    // the refresh finishes late, and keeps its tokens and clears the failure it was counted as
    Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
      assertEquals(rotated.refresh_token(), authContext.getRefreshToken().token());
      assertEquals(0, authContext.getFailedTokenRefreshAttempts());
    });
  }

  @Test
  void aLateSuccessShouldWaitForTheDeadlinesFailureToBeCounted() throws Throwable {
    var authContext = signedInWithShortRefreshDeadline();
    // long enough that the refreshing thread has added its stages before the deadline fires
    Mockito.doReturn(Duration.ofSeconds(1)).when(authContext).refreshDeadline();
    var exchanges = Mockito.spy(Promise.<AuthContext>promise());
    var exchangesEnd = exchanges.future();
    Mockito.doReturn(exchangesEnd).when(authContext).bareRefresh(Mockito.any());
    var accountingStarted = new CountDownLatch(1);
    var finishAccounting = new CountDownLatch(1);
    var paused = new AtomicBoolean();
    // the deadline's failure accounting runs on the event loop, and pauses as it starts
    Mockito.doAnswer(invocation -> {
      if (Context.isOnEventLoopThread() && paused.compareAndSet(false, true)) {
        accountingStarted.countDown();
        assertTrue(finishAccounting.await(5, TimeUnit.SECONDS), "accounting never resumed");
      }
      return invocation.callRealMethod();
    }).when(authContext).now();
    // a stall on the refreshing thread: the late-success join (the exchanges' second listener)
    // isn't added until the deadline has fired and its accounting is under way
    var listeners = new AtomicInteger();
    Mockito.doAnswer(invocation -> {
      if (listeners.incrementAndGet() == 2) {
        assertTrue(accountingStarted.await(5, TimeUnit.SECONDS), "the deadline never fired");
      }
      return invocation.callRealMethod();
    }).when((FutureInternal<AuthContext>) exchangesEnd).addListener(Mockito.any());

    CompletableFuture.supplyAsync(() -> authContext.refresh(null)).get(5, TimeUnit.SECONDS);
    exchanges.complete(authContext);
    finishAccounting.countDown();

    // the success, applied once the failure is counted, clears it for good
    Awaitility.await().atMost(Duration.ofSeconds(5))
        .until(() -> !authContext.isRefreshInFlight());
    Awaitility.await().during(Duration.ofMillis(300)).atMost(Duration.ofSeconds(1))
        .untilAsserted(() -> assertEquals(0, authContext.getFailedTokenRefreshAttempts()));
  }

  @Test
  void aRefreshWhoseFailureCannotBeCountedShouldStillFailWithItsDeadline() throws Throwable {
    var authContext = signedInWithShortRefreshDeadline();
    // long enough that the refreshing thread has added its stages before the deadline fires
    Mockito.doReturn(Duration.ofSeconds(1)).when(authContext).refreshDeadline();
    Promise<AuthContext> exchanges = Promise.promise();
    Mockito.doReturn(exchanges.future()).when(authContext).bareRefresh(Mockito.any());
    var thrown = new AtomicBoolean();
    // counting the deadline's failure, on the event loop, throws
    Mockito.doAnswer(invocation -> {
      if (Context.isOnEventLoopThread() && thrown.compareAndSet(false, true)) {
        throw new IllegalStateException("couldn't count the failure");
      }
      return invocation.callRealMethod();
    }).when(authContext).now();

    var outcome = authContext.refresh(null)
        .map(result -> (Object) result)
        .recover(Future::succeededFuture)
        .toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    exchanges.fail(new IllegalStateException("never answered"));

    assertTrue(thrown.get());
    assertInstanceOf(TimeoutException.class, outcome);
  }

  @Test
  void aRefreshPastItsDeadlineShouldHoldTheSlotUntilItEnds() throws Throwable {
    var authContext = signedInWithShortRefreshDeadline();
    ccloudTestUtil.expectRefreshTokenExchangeRequest(authContext.getRefreshToken().token());
    // the control plane token arrives after the deadline
    serveSignInTokens("control-plane-token", "data-plane-token", 1_000);

    awaitFailure(authContext.refresh(null));
    awaitFailure(authContext.refresh(null));

    // CCloud rotates refresh tokens, so a second refresh mustn't send the old one meanwhile
    assertTrue(authContext.isRefreshInFlight());
    wireMock.verifyThat(1, WireMock.postRequestedFor(WireMock.urlPathEqualTo("/oauth/token")));
    Awaitility.await().atMost(Duration.ofSeconds(5))
        .until(() -> !authContext.isRefreshInFlight());
  }

  @Test
  void aCallerJoiningARefreshThatAlreadyMissedItsDeadlineShouldGetAFreshRefresh()
      throws Throwable {
    var authContext = Mockito.spy(new CCloudOAuthContext());
    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    var deadline = new AtomicReference<>(Duration.ofMillis(200));
    Mockito.doAnswer(invocation -> deadline.get()).when(authContext).refreshDeadline();
    var rotated = ccloudTestUtil.expectRefreshTokenExchangeRequest(
        authContext.getRefreshToken().token()
    );
    ccloudTestUtil.expectRefreshTokenExchangeRequest(rotated.refresh_token());
    // the control plane token arrives after the first refresh's 200ms deadline
    serveSignInTokens("control-plane-token", "data-plane-token", 600);
    awaitFailure(authContext.refresh(null));
    deadline.set(Duration.ofSeconds(5));

    // the first refresh is still running, but has already failed for its own caller
    var joined = authContext.refreshIgnoreFailures(null);

    joined.toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
  }

  @Test
  void aRefreshForAnotherOrganizationShouldStopWaitingAtItsOwnDeadline() throws Throwable {
    var authContext = signedInWithShortRefreshDeadline();
    ccloudTestUtil.expectRefreshTokenExchangeRequest(authContext.getRefreshToken().token());
    // the running refresh holds the slot for about 1s
    serveSignInTokens("control-plane-token", "data-plane-token", 1_000);
    var first = authContext.refresh(null);
    var started = System.nanoTime();

    awaitFailure(authContext.refreshIgnoreFailures("org-2"));

    var elapsed = Duration.ofNanos(System.nanoTime() - started);
    assertTrue(elapsed.toMillis() < 800, "waited for the other refresh: " + elapsed);
    awaitCompletion(first);
    Awaitility.await().atMost(Duration.ofSeconds(5))
        .until(() -> !authContext.isRefreshInFlight());
    // it gave up before the slot was free, so it never sent its own exchange
    Thread.sleep(500);
    wireMock.verifyThat(
        1,
        WireMock.postRequestedFor(WireMock.urlEqualTo("/oauth/token"))
            .withRequestBody(WireMock.containing("refresh_token="))
    );
  }

  @Test
  void aRefreshForAnotherOrganizationShouldNotStartWithTooLittleOfItsDeadlineLeft()
      throws Throwable {
    var authContext = Mockito.spy(new CCloudOAuthContext());
    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    Mockito.doReturn(Duration.ofSeconds(1)).when(authContext).refreshDeadline();
    wireMock.resetRequests();
    ccloudTestUtil.expectRefreshTokenExchangeRequest(authContext.getRefreshToken().token());
    // the running refresh frees the slot about 900ms in, near the end of the other one's 1s
    serveSignInTokens("control-plane-token", "data-plane-token", 900);
    var first = authContext.refresh(null);
    Thread.sleep(50);

    awaitFailure(authContext.refreshIgnoreFailures("org-2"));

    awaitCompletion(first);
    Awaitility.await().atMost(Duration.ofSeconds(5))
        .until(() -> !authContext.isRefreshInFlight());
    // a refresh started then would outlive its caller and could still store tokens for org-2
    Thread.sleep(500);
    wireMock.verifyThat(
        1,
        WireMock.postRequestedFor(WireMock.urlEqualTo("/oauth/token"))
            .withRequestBody(WireMock.containing("refresh_token="))
    );
  }

  @Test
  void aCallerJoiningAnotherCallersRefreshShouldStopWaitingAtItsOwnDeadline() throws Throwable {
    var authContext = Mockito.spy(new CCloudOAuthContext());
    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    var deadline = new AtomicReference<>(Duration.ofSeconds(5));
    Mockito.doAnswer(invocation -> deadline.get()).when(authContext).refreshDeadline();
    var rotated = ccloudTestUtil.expectRefreshTokenExchangeRequest(
        authContext.getRefreshToken().token()
    );
    ccloudTestUtil.expectRefreshTokenExchangeRequest(rotated.refresh_token());
    serveSignInTokens("control-plane-token", "data-plane-token");
    // the first refresh frees the slot about 300ms in, and org-2's runs well past the joining
    // caller's 1s deadline
    serveSessionsWithDelays(300, 2_000);
    var first = authContext.refresh(null);
    // waits for the first refresh, then starts org-2's with its own 5s deadline
    var starter = authContext.refreshIgnoreFailures("org-2");
    deadline.set(Duration.ofSeconds(1));
    var started = System.nanoTime();

    // waits too, then finds org-2's refresh running and joins it
    var joined = authContext.refreshIgnoreFailures("org-2");
    awaitCompletion(joined);

    var elapsed = Duration.ofNanos(System.nanoTime() - started);
    assertTrue(elapsed.toMillis() < 1_500, "waited past its 1s deadline: " + elapsed);
    assertInstanceOf(TimeoutException.class, joined.cause());
    awaitCompletion(first);
    awaitCompletion(starter);
  }

  @Test
  void refreshThatFailsAfterItsDeadlineShouldCountOnce() throws Throwable {
    var authContext = signedInWithShortRefreshDeadline();
    wireMock.register(
        WireMock.post("/oauth/token")
            .withRequestBody(WireMock.containing("refresh_token="))
            .atPriority(1)
            .willReturn(WireMock.aResponse().withStatus(503).withFixedDelay(500).withBody("{}"))
    );

    awaitFailure(authContext.refresh(null));
    // the 503 lands 500ms in, after the 200ms deadline; wait past it so a second count would show
    Thread.sleep(1_000);

    assertEquals(1, authContext.getFailedTokenRefreshAttempts());
  }

  @Test
  void refreshThatFailsAtOnceShouldNotLeaveARefreshInFlight() throws Throwable {
    var authContext = new CCloudOAuthContext();

    awaitFailure(authContext.refresh(null));
    awaitFailure(authContext.refresh(null));

    assertFalse(authContext.isRefreshInFlight());
  }

  /**
   * A signed-in context whose refreshes count as failed after 200ms.
   */
  private CCloudOAuthContext signedInWithShortRefreshDeadline() throws Exception {
    var authContext = Mockito.spy(new CCloudOAuthContext());
    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    Mockito.doReturn(Duration.ofMillis(200)).when(authContext).refreshDeadline();
    wireMock.resetRequests();
    return authContext;
  }

  private void delayRefreshTokenExchanges(CCloudTestUtil.AccessToken response) {
    wireMock.register(
        WireMock.post("/oauth/token")
            .withRequestBody(WireMock.containing("refresh_token="))
            .atPriority(1)
            .willReturn(WireMock.aResponse()
                .withStatus(201)
                // well past signedInWithShortRefreshDeadline's 200ms
                .withFixedDelay(1_000)
                .withBody(new ObjectMapper().valueToTree(response).toString()))
    );
  }

  private void serveSignInTokens(String controlPlaneJwt, String dataPlaneJwt) {
    serveSignInTokens(controlPlaneJwt, dataPlaneJwt, 0);
  }

  private void serveSignInTokens(String controlPlaneJwt, String dataPlaneJwt, int delayMs) {
    var session = loadResource("ccloud-oauth-mock-responses/control-plane-token.json")
        .replace("\"token\": \"foo\"", "\"token\": \"%s\"".formatted(controlPlaneJwt));
    wireMock.register(
        WireMock.post("/api/sessions")
            .atPriority(1)
            .willReturn(WireMock.aResponse()
                .withStatus(201)
                .withFixedDelay(delayMs)
                .withHeader("Set-Cookie", "auth_token=" + controlPlaneJwt)
                .withBody(session))
    );
    wireMock.register(
        WireMock.post("/api/access_tokens")
            .atPriority(1)
            .willReturn(WireMock.aResponse()
                .withStatus(201)
                .withBody("{\"error\":null,\"regional_token\":\"r\",\"token\":\"%s\"}"
                    .formatted(dataPlaneJwt)))
    );
  }

  /**
   * Answer the first control-plane token request after {@code firstDelayMs}, and later ones
   * after {@code laterDelayMs}.
   */
  private void serveSessionsWithDelays(int firstDelayMs, int laterDelayMs) {
    var session = loadResource("ccloud-oauth-mock-responses/control-plane-token.json")
        .replace("\"token\": \"foo\"", "\"token\": \"control-plane-token\"");
    wireMock.register(
        WireMock.post("/api/sessions")
            .inScenario("sessions")
            .whenScenarioStateIs(Scenario.STARTED)
            .willSetStateTo("later")
            .atPriority(1)
            .willReturn(WireMock.aResponse()
                .withStatus(201)
                .withFixedDelay(firstDelayMs)
                .withHeader("Set-Cookie", "auth_token=control-plane-token")
                .withBody(session))
    );
    wireMock.register(
        WireMock.post("/api/sessions")
            .inScenario("sessions")
            .whenScenarioStateIs("later")
            .atPriority(1)
            .willReturn(WireMock.aResponse()
                .withStatus(201)
                .withFixedDelay(laterDelayMs)
                .withHeader("Set-Cookie", "auth_token=control-plane-token")
                .withBody(session))
    );
  }

  private void failTokenExchanges() {
    wireMock.register(
        WireMock.post("/oauth/token")
            .atPriority(1)
            .willReturn(WireMock.aResponse().withStatus(503).withBody("{}"))
    );
  }

  private void failTokenExchangesSlowly() {
    wireMock.register(
        WireMock.post("/oauth/token")
            .atPriority(1)
            .willReturn(WireMock.aResponse().withFixedDelay(500).withStatus(503).withBody("{}"))
    );
  }

  /**
   * Start a refresh with the clock at {@code startedAt}, and move it to {@code failedAt} while
   * the slow token exchange is still running, so the failure lands then.
   */
  private static void failRefreshBetween(
      CCloudOAuthContext authContext,
      AtomicReference<Instant> clock,
      Instant startedAt,
      Instant failedAt
  ) throws Exception {
    clock.set(startedAt);
    var refresh = authContext.refresh(null);
    clock.set(failedAt);
    awaitFailure(refresh);
  }

  private static void awaitCompletion(Future<?> future) throws Exception {
    future
        .map(result -> (Object) result)
        .recover(Future::succeededFuture)
        .toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
  }

  private static void awaitFailure(Future<?> future) throws Exception {
    var outcome = future
        .map(result -> (Object) result)
        .recover(Future::succeededFuture)
        .toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
    assertTrue(outcome instanceof Throwable, "expected a failure, got " + outcome);
  }

  private static String jwt(String claims) {
    var encoder = java.util.Base64.getUrlEncoder().withoutPadding();
    return "%s.%s.signature".formatted(
        encoder.encodeToString("{\"alg\":\"none\"}".getBytes(StandardCharsets.UTF_8)),
        encoder.encodeToString(claims.getBytes(StandardCharsets.UTF_8))
    );
  }

  private static CCloudOAuthContext.RefreshFailures failures(int attempts, Instant firstFailedAt) {
    return new CCloudOAuthContext.RefreshFailures(attempts, firstFailedAt, firstFailedAt);
  }

  @Test
  void refreshShouldReturnFailedFutureIfTheRefreshTokenIsAbsent() throws Throwable {
    var testContext = new VertxTestContext();
    var authContext = new CCloudOAuthContext();

    authContext
        .refresh(null)
        .onComplete(
            testContext.failing(failure ->
                testContext.verify(() -> {
                  assertEquals(
                      "Refresh token is missing.",
                      failure.getMessage());
                  assertEquals(
                      "io.confluent.idesidecar.restapi.exceptions."
                          + "CCloudAuthenticationFailedException",
                      failure.getClass().getCanonicalName()
                  );
                  // Error related to token refresh should be present
                  assertNotNull(authContext.getErrors().tokenRefresh());
                  testContext.completeNow();
                })));

    assertTrue(testContext.awaitCompletion(AWAIT_COMPLETION_TIMEOUT_SEC, TimeUnit.SECONDS));

    if (testContext.failed()) {
      throw testContext.causeOfFailure();
    }
  }

  @Test
  void resetShouldVoidAllTokensAndErrors() throws Throwable {
    var testContext = new VertxTestContext();
    var authContext = new CCloudOAuthContext();

    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .onComplete(
            testContext.succeeding(authenticatedAuthContext ->
                testContext.verify(() -> {
                  // Make sure that we got some tokens
                  assertNotNull(authContext.getControlPlaneToken());
                  assertNotNull(authContext.getDataPlaneToken());
                  // The auth context will expire at some point
                  assertTrue(authContext.expiresAt().isPresent());

                  authContext.reset();

                  // Neither errors nor failed token refresh attempts
                  assertEquals(new AuthErrors(), authContext.getErrors());
                  assertEquals(0, authContext.getFailedTokenRefreshAttempts());
                  // All tokens are gone
                  assertNull(authContext.getRefreshToken());
                  assertNull(authContext.getControlPlaneToken());
                  assertNull(authContext.getDataPlaneToken());
                  // The auth context will not expire because it does not hold any tokens
                  assertTrue(authContext.expiresAt().isEmpty());

                  testContext.completeNow();
                })));

    assertTrue(testContext.awaitCompletion(AWAIT_COMPLETION_TIMEOUT_SEC, TimeUnit.SECONDS));

    if (testContext.failed()) {
      throw testContext.causeOfFailure();
    }
  }

  @Test
  void getSignInUriShouldReturnAValidUri() {
    var authContext = new CCloudOAuthContext();

    var signInUri = authContext.getSignInUri();

    assertTrue(isValidURL(signInUri));
    assertThat(signInUri, containsString("state=" + authContext.getOauthState()));
  }

  @Test
  void getUserEmailShouldReturnThePrincipalsEmailIfAuthenticated() throws Throwable {
    var testContext = new VertxTestContext();
    var authContext = new CCloudOAuthContext();

    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .onComplete(
            testContext.succeeding(authenticatedAuthContext ->
                testContext.verify(() -> {
                  // we know that the control plane token expires first
                  assertEquals(
                      "ssprenger+test@confluent.io",
                      authenticatedAuthContext.getUserEmail());
                  testContext.completeNow();
                })));

    assertTrue(testContext.awaitCompletion(AWAIT_COMPLETION_TIMEOUT_SEC, TimeUnit.SECONDS));

    if (testContext.failed()) {
      throw testContext.causeOfFailure();
    }
  }

  @Test
  void getUserEmailShouldReturnPlaceholderIfNotAuthenticated() {
    var authContext = new CCloudOAuthContext();
    assertEquals("UNKNOWN", authContext.getUserEmail());
  }

  /**
   * Verifies that when {@code /oauth/token} returns 429 on the first call and the default
   * success response on the retry, the auth flow completes transparently. Exercises the full
   * {@link io.confluent.idesidecar.restapi.util.CCloudHttpSender#send} chain wired into the
   * auth path.
   */
  @Test
  void shouldRetryOnOAuthToken429AndSucceed() throws Throwable {
    // arrange: override /oauth/token to return 429 once, then advance scenario state so the
    // default low-priority stub serves the retry with the proper auth body
    wireMock.register(
        WireMock.post("/oauth/token")
            .inScenario("oauth-token-rate-limit")
            .whenScenarioStateIs(Scenario.STARTED)
            .willReturn(
                WireMock.aResponse()
                    .withStatus(429)
                    .withHeader("Retry-After", "1")
                    .withHeader("X-RateLimit-Limit", "10")
                    .withHeader("X-RateLimit-Remaining", "0")
                    .withHeader("X-RateLimit-Reset", "1")
                    .withBody("{\"error\":\"rate_limited\","
                        + "\"error_description\":\"too many requests\"}"))
            .willSetStateTo("retried")
            .atPriority(100)
    );

    var testContext = new VertxTestContext();
    var authContext = new CCloudOAuthContext();

    // act + assert: auth completes despite the initial 429
    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .onComplete(
            testContext.succeeding(authenticatedContext ->
                testContext.verify(() -> {
                  assertNotNull(authenticatedContext.getControlPlaneToken());
                  assertNotNull(authenticatedContext.getDataPlaneToken());
                  assertNull(authenticatedContext.getErrors().signIn());
                  testContext.completeNow();
                })));

    assertTrue(testContext.awaitCompletion(RATE_LIMIT_TIMEOUT_SEC, TimeUnit.SECONDS));
    if (testContext.failed()) {
      throw testContext.causeOfFailure();
    }
  }

  /**
   * Verifies that sustained 429 responses from {@code /oauth/token} surface as a failed Future
   * carrying {@link TooManyRequestsException} after retries are exhausted, rather than hanging
   * indefinitely or being swallowed.
   */
  @Test
  void shouldFailAuthAfterRetryExhaustionOn429() throws Throwable {
    // arrange: /oauth/token always returns 429 (high priority overrides the default success stub)
    wireMock.register(
        WireMock.post("/oauth/token")
            .willReturn(
                WireMock.aResponse()
                    .withStatus(429)
                    .withHeader("Retry-After", "1")
                    .withHeader("X-RateLimit-Limit", "10")
                    .withHeader("X-RateLimit-Remaining", "0")
                    .withHeader("X-RateLimit-Reset", "1")
                    .withBody("{\"error\":\"rate_limited\","
                        + "\"error_description\":\"too many requests\"}"))
            .atPriority(100)
    );

    var testContext = new VertxTestContext();
    var authContext = new CCloudOAuthContext();

    // act + assert: future fails with TooManyRequestsException after retries exhaust
    authContext.createTokensFromAuthorizationCode(FAKE_AUTHORIZATION_CODE, null)
        .onComplete(
            testContext.failing(failure ->
                testContext.verify(() -> {
                  assertEquals(
                      TooManyRequestsException.class.getCanonicalName(),
                      failure.getClass().getCanonicalName());
                  testContext.completeNow();
                })));

    assertTrue(testContext.awaitCompletion(RATE_LIMIT_TIMEOUT_SEC, TimeUnit.SECONDS));
    if (testContext.failed()) {
      throw testContext.causeOfFailure();
    }
  }

  boolean isValidURL(String url) {
    try {
      new URI(url).toURL();
      return true;
    } catch (MalformedURLException | URISyntaxException e) {
      return false;
    }
  }

  private static long logged(LogCapture logs, Level level, String text) {
    return logs.messages(level).stream()
        .filter(message -> message != null && message.contains(text))
        .count();
  }

  private static <T> T await(Future<T> future) throws Exception {
    return future.toCompletionStage().toCompletableFuture()
        .get(AWAIT_COMPLETION_TIMEOUT_SEC, TimeUnit.SECONDS);
  }
}
