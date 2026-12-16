package io.confluent.idesidecar.restapi.connections;

import static io.confluent.idesidecar.restapi.connections.CCloudConnectionState.INITIAL_STATUS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.confluent.idesidecar.restapi.auth.CCloudOAuthContext;
import io.confluent.idesidecar.restapi.auth.Token;
import io.confluent.idesidecar.restapi.connections.ConnectionState.StateChangedListener;
import io.confluent.idesidecar.restapi.auth.AuthErrors;
import io.confluent.idesidecar.restapi.auth.SessionCheckSupersededException;
import io.confluent.idesidecar.restapi.exceptions.TooManyRequestsException;
import io.confluent.idesidecar.restapi.exceptions.TransientServerErrorException;
import io.confluent.idesidecar.restapi.models.ConnectionSpec;
import io.confluent.idesidecar.restapi.models.ConnectionSpec.ConnectionType;
import io.confluent.idesidecar.restapi.models.ConnectionStatus;
import io.confluent.idesidecar.restapi.models.ConnectionStatus.ConnectedState;
import io.confluent.idesidecar.restapi.testutil.LogCapture;
import io.confluent.idesidecar.restapi.util.RedactUrlsLogFilter;
import io.netty.channel.ConnectTimeoutException;
import io.quarkus.test.junit.QuarkusTest;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.impl.NoStackTraceTimeoutException;
import io.vertx.junit5.VertxTestContext;
import java.net.ConnectException;
import java.net.UnknownHostException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import org.junit.jupiter.api.Test;

@QuarkusTest
public class CCloudConnectionTest {

  private static final int AWAIT_COMPLETION_TIMEOUT_SEC = 5;
  // vert.x's message when a request hits production's 20s request timeout
  private static final String CHECK_JWT_TIMEOUT = "The timeout period of 20000ms has been exceeded";
  // production's default (application.yml); the test profile sets 0
  private static final Duration HEALTHY_INTERVAL = Duration.ofSeconds(60);
  // past the longest jittered interval (60s x 1.2), with room to spare
  private static final Duration WELL_PAST_THE_INTERVAL = HEALTHY_INTERVAL.multipliedBy(2);

  @Test
  void getStatusShouldReturnInitialStatusForNewConnections() {
    var mockListener = mock(StateChangedListener.class);
    var connectionState = ConnectionStates.from(
        new ConnectionSpec("1", "foo", ConnectionType.CCLOUD),
        mockListener
    );
    assertEquals(ConnectionStatus.INITIAL_CCLOUD_STATUS, connectionState.getStatus());
  }

  @Test
  void refreshStatusShouldReturnInitialStatusForConnectionsWithoutTokens() throws Throwable {
    var mockListener = mock(StateChangedListener.class);
    var connectionState = ConnectionStates.from(
        new ConnectionSpec("1", "foo", ConnectionType.CCLOUD),
        mockListener
    );

    var testContext = new VertxTestContext();
    connectionState.refreshStatus()
        .onComplete(
            testContext.succeeding(status ->
                testContext.verify(() -> {
                  assertEquals(
                      ConnectionStatus.INITIAL_CCLOUD_STATUS,
                      status
                  );
                  testContext.completeNow();
                })));

    assertTrue(testContext.awaitCompletion(AWAIT_COMPLETION_TIMEOUT_SEC, TimeUnit.SECONDS));

    if (testContext.failed()) {
      throw testContext.causeOfFailure();
    }
  }

  @Test
  void refreshStatusShouldReturnNoneIfRefreshTokenIsMissing() throws Throwable {
    var testContext = new VertxTestContext();
    var connectionState = spyCCloudConnectionState(
        true,
        false,
        true,
        true,
        false,
        false
    );
    connectionState.refreshStatus()
        .onComplete(
            testContext.succeeding(status ->
                testContext.verify(() -> {
                  assertEquals(
                      ConnectedState.NONE,
                      status.ccloud().state()
                  );
                  testContext.completeNow();
                })));

    assertTrue(testContext.awaitCompletion(AWAIT_COMPLETION_TIMEOUT_SEC, TimeUnit.SECONDS));

    if (testContext.failed()) {
      throw testContext.causeOfFailure();
    }
  }

  @Test
  void refreshStatusShouldReturnNoneIfControlPlaneTokenIsMissing() throws Throwable {
    var testContext = new VertxTestContext();
    var connectionState = spyCCloudConnectionState(
        true,
        true,
        false,
        true,
        false,
        false
    );
    connectionState.refreshStatus()
        .onComplete(
            testContext.succeeding(status ->
                testContext.verify(() -> {
                  assertEquals(
                      ConnectedState.NONE,
                      status.ccloud().state()
                  );
                  testContext.completeNow();
                })));

    assertTrue(testContext.awaitCompletion(AWAIT_COMPLETION_TIMEOUT_SEC, TimeUnit.SECONDS));

    if (testContext.failed()) {
      throw testContext.causeOfFailure();
    }
  }

  @Test
  void refreshStatusShouldReturnNoneIfDataPlaneTokenIsMissing() throws Throwable {
    var testContext = new VertxTestContext();
    var connectionState = spyCCloudConnectionState(
        true,
        true,
        true,
        false,
        false,
        false
    );
    connectionState.refreshStatus()
        .onComplete(
            testContext.succeeding(status ->
                testContext.verify(() -> {
                  assertEquals(
                      ConnectedState.NONE,
                      status.ccloud().state()
                  );
                  testContext.completeNow();
                })));

    assertTrue(testContext.awaitCompletion(AWAIT_COMPLETION_TIMEOUT_SEC, TimeUnit.SECONDS));

    if (testContext.failed()) {
      throw testContext.causeOfFailure();
    }
  }

  @Test
  void refreshStatusShouldReturnInitialStatusIfEndOfLifetimeIsReached() throws Throwable {
    var testContext = new VertxTestContext();
    var connectionState = spyCCloudConnectionState(
        true,
        true,
        true,
        true,
        false,
        true
    );

    connectionState.refreshStatus()
        .onComplete(
            testContext.succeeding(status ->
                testContext.verify(() -> {
                  assertEquals(
                      INITIAL_STATUS.ccloud(),
                      status.ccloud()
                  );
                  testContext.completeNow();
                })));

    assertTrue(testContext.awaitCompletion(AWAIT_COMPLETION_TIMEOUT_SEC, TimeUnit.SECONDS));

    if (testContext.failed()) {
      throw testContext.causeOfFailure();
    }
  }

  @Test
  void refreshStatusShouldReturnSuccessIfAuthenticationSucceeds() throws Throwable {
    var testContext = new VertxTestContext();
    var connectionState = spyCCloudConnectionState(
        true,
        true,
        true,
        true,
        false,
        false
    );
    connectionState.refreshStatus()
        .onComplete(
            testContext.succeeding(status ->
                testContext.verify(() -> {
                  assertEquals(
                      ConnectedState.SUCCESS,
                      status.ccloud().state()
                  );
                  testContext.completeNow();
                })));

    assertTrue(testContext.awaitCompletion(AWAIT_COMPLETION_TIMEOUT_SEC, TimeUnit.SECONDS));

    if (testContext.failed()) {
      throw testContext.causeOfFailure();
    }
  }

  @Test
  void refreshStatusShouldReturnExpiredIfAuthenticationFails() throws Throwable {
    var testContext = new VertxTestContext();
    var connectionState = spyCCloudConnectionState(
        false,
        true,
        true,
        true,
        false,
        false
    );
    connectionState.refreshStatus()
        .onComplete(
            testContext.succeeding(status ->
                testContext.verify(() -> {
                  assertEquals(
                      ConnectedState.EXPIRED,
                      status.ccloud().state()
                  );
                  testContext.completeNow();
                })));

    assertTrue(testContext.awaitCompletion(AWAIT_COMPLETION_TIMEOUT_SEC, TimeUnit.SECONDS));

    if (testContext.failed()) {
      throw testContext.causeOfFailure();
    }
  }

  @Test
  void refreshStatusShouldReturnFailedForConnectionsWithNonTransientError() throws Throwable {
    var testContext = new VertxTestContext();
    var connectionState = spyCCloudConnectionState(
        false,
        true,
        true,
        true,
        true,
        false
    );
    connectionState.refreshStatus()
        .onComplete(
            testContext.succeeding(status ->
                testContext.verify(() -> {
                  assertEquals(
                      ConnectedState.FAILED,
                      status.ccloud().state()
                  );
                  testContext.completeNow();
                })));

    assertTrue(testContext.awaitCompletion(AWAIT_COMPLETION_TIMEOUT_SEC, TimeUnit.SECONDS));

    if (testContext.failed()) {
      throw testContext.causeOfFailure();
    }
  }

  @Test
  void refreshStatusShouldKeepLastStatusWithTheNewErrorIfAuthStatusCheckTimesOut()
      throws Throwable {
    var connectionState = spyCCloudConnectionState(true, true, true, true, false, false);
    var authContext = ((CCloudConnectionState) connectionState).getOauthContext();
    var healthy = refreshStatus(connectionState);
    when(authContext.checkAuthenticationStatus(any())).thenReturn(Future.failedFuture(
        new CompletionException(new NoStackTraceTimeoutException(CHECK_JWT_TIMEOUT))
    ));
    when(authContext.getErrors())
        .thenReturn(new AuthErrors().withAuthStatusCheck(CHECK_JWT_TIMEOUT));

    var afterTimeout = refreshStatus(connectionState);

    assertEquals(ConnectedState.SUCCESS, healthy.ccloud().state());
    assertEquals(ConnectedState.SUCCESS, afterTimeout.ccloud().state());
    assertEquals(healthy.ccloud().requiresAuthenticationAt(),
        afterTimeout.ccloud().requiresAuthenticationAt());
    assertEquals(CHECK_JWT_TIMEOUT, afterTimeout.ccloud().errors().authStatusCheck().message());
    assertSame(afterTimeout, connectionState.getStatus());
  }

  @Test
  void refreshStatusShouldLogOnlyTheFirstOfARunOfInconclusiveChecksAtError() throws Throwable {
    var connectionState = spyCCloudConnectionState(true, true, true, true, false, false);
    var authContext = ((CCloudConnectionState) connectionState).getOauthContext();
    refreshStatus(connectionState);

    List<String> problems;
    List<String> infos;
    try (var logs = LogCapture.of(CCloudConnectionState.class)) {
      when(authContext.checkAuthenticationStatus(any())).thenReturn(Future.failedFuture(
          new NoStackTraceTimeoutException(CHECK_JWT_TIMEOUT)
      ));
      refreshStatus(connectionState);
      refreshStatus(connectionState);
      refreshStatus(connectionState);
      when(authContext.checkAuthenticationStatus(any())).thenReturn(Future.succeededFuture(true));
      refreshStatus(connectionState);
      problems = logs.messagesAtLeast(Level.WARNING);
      infos = logs.messages(Level.INFO);
    }

    assertEquals(1, problems.size(), problems.toString());
    assertTrue(problems.getFirst().contains("keeping it connected"), problems.toString());
    assertEquals(1, infos.size(), infos.toString());
    assertTrue(infos.getFirst().contains("after 3 failed checks"), infos.toString());
  }

  @Test
  void refreshStatusShouldLogOnlyTheFirstOfARunOfFailedChecksThatExpireAtError() throws Throwable {
    var connectionState = spyCCloudConnectionState(true, true, true, true, false, false);
    var authContext = ((CCloudConnectionState) connectionState).getOauthContext();
    refreshStatus(connectionState);

    List<String> problems;
    try (var logs = LogCapture.of(CCloudConnectionState.class)) {
      when(authContext.checkAuthenticationStatus(any()))
          .thenReturn(Future.failedFuture(new IllegalStateException("connection reset")));
      refreshStatus(connectionState);
      refreshStatus(connectionState);
      refreshStatus(connectionState);
      problems = logs.messagesAtLeast(Level.WARNING);
    }

    assertEquals(ConnectedState.EXPIRED, connectionState.getStatus().ccloud().state());
    assertEquals(1, problems.size(), problems.toString());
  }

  @Test
  void refreshStatusShouldLogAtErrorWhenAFailedCheckExpiresAConnectedSession() throws Throwable {
    var connectionState = spyCCloudConnectionState(true, true, true, true, false, false);
    var authContext = ((CCloudConnectionState) connectionState).getOauthContext();
    refreshStatus(connectionState);

    List<String> problems;
    try (var logs = LogCapture.of(CCloudConnectionState.class)) {
      when(authContext.checkAuthenticationStatus(any()))
          .thenReturn(Future.failedFuture(new NoStackTraceTimeoutException(CHECK_JWT_TIMEOUT)));
      refreshStatus(connectionState);
      refreshStatus(connectionState);
      when(authContext.checkAuthenticationStatus(any()))
          .thenReturn(Future.failedFuture(new IllegalStateException("connection reset")));
      refreshStatus(connectionState);
      problems = logs.messagesAtLeast(Level.WARNING);
    }

    assertEquals(ConnectedState.EXPIRED, connectionState.getStatus().ccloud().state());
    assertEquals(2, problems.size(), problems.toString());
  }

  @Test
  void refreshStatusShouldStartANewRunOfFailedChecksForANewSession() throws Throwable {
    var connectionState = spyCCloudConnectionState(true, true, true, true, false, false);
    var authContext = ((CCloudConnectionState) connectionState).getOauthContext();
    refreshStatus(connectionState);
    when(authContext.checkAuthenticationStatus(any()))
        .thenReturn(Future.failedFuture(new IllegalStateException("connection reset")));
    refreshStatus(connectionState);
    refreshStatus(connectionState);

    List<String> problems;
    try (var logs = LogCapture.of(CCloudConnectionState.class)) {
      // signed in again
      when(authContext.getControlPlaneToken())
          .thenReturn(new Token("new-control-plane-token", Instant.now()));
      refreshStatus(connectionState);
      problems = logs.messagesAtLeast(Level.WARNING);
    }

    assertEquals(1, problems.size(), problems.toString());
  }

  @Test
  void refreshStatusShouldNotStartANewRunOfFailedChecksOnARejection() throws Throwable {
    var connectionState = spyCCloudConnectionState(false, true, true, true, false, false);
    var authContext = ((CCloudConnectionState) connectionState).getOauthContext();
    var timeout = Future.<Boolean>failedFuture(new NoStackTraceTimeoutException(CHECK_JWT_TIMEOUT));
    var rejection = Future.succeededFuture(false);

    List<String> problems;
    try (var logs = LogCapture.of(CCloudConnectionState.class)) {
      for (var answer : List.of(rejection, timeout, rejection, timeout, rejection)) {
        when(authContext.checkAuthenticationStatus(any())).thenReturn(answer);
        refreshStatus(connectionState);
      }
      problems = logs.messagesAtLeast(Level.WARNING);
    }

    assertEquals(ConnectedState.EXPIRED, connectionState.getStatus().ccloud().state());
    assertEquals(1, problems.size(), problems.toString());
  }

  @Test
  void refreshStatusShouldKeepLastStatusIfCCloudAnswersTheCheckWithAServerError() throws Throwable {
    var connectionState = spyCCloudConnectionState(true, true, true, true, false, false);
    var authContext = ((CCloudConnectionState) connectionState).getOauthContext();
    refreshStatus(connectionState);
    when(authContext.checkAuthenticationStatus(any())).thenReturn(Future.failedFuture(
        new TransientServerErrorException(
            "https://confluent.cloud/api/check_jwt", 503, -1, new RuntimeException("503")
        )
    ));

    var afterServerError = refreshStatus(connectionState);

    assertEquals(ConnectedState.SUCCESS, afterServerError.ccloud().state());
  }

  @Test
  void refreshStatusShouldKeepLastStatusIfAuthStatusCheckIsRateLimited() throws Throwable {
    var connectionState = spyCCloudConnectionState(true, true, true, true, false, false);
    var authContext = ((CCloudConnectionState) connectionState).getOauthContext();
    refreshStatus(connectionState);
    when(authContext.checkAuthenticationStatus(any())).thenReturn(Future.failedFuture(
        new TooManyRequestsException("https://confluent.cloud/api/check_jwt", 30)
    ));

    var afterRateLimit = refreshStatus(connectionState);

    assertEquals(ConnectedState.SUCCESS, afterRateLimit.ccloud().state());
  }

  @Test
  void refreshStatusShouldKeepLastStatusIfTheCheckedTokenWasReplaced() throws Throwable {
    var connectionState = spyCCloudConnectionState(true, true, true, true, false, false);
    var authContext = ((CCloudConnectionState) connectionState).getOauthContext();
    refreshStatus(connectionState);
    when(authContext.checkAuthenticationStatus(any()))
        .thenReturn(Future.failedFuture(new SessionCheckSupersededException()));

    var afterReplacement = refreshStatus(connectionState);

    assertEquals(ConnectedState.SUCCESS, afterReplacement.ccloud().state());
  }

  @Test
  void refreshStatusShouldKeepLastStatusIfAuthStatusCheckCannotConnectInTime() throws Throwable {
    var connectionState = spyCCloudConnectionState(true, true, true, true, false, false);
    var authContext = ((CCloudConnectionState) connectionState).getOauthContext();
    var healthy = refreshStatus(connectionState);
    when(authContext.checkAuthenticationStatus(any())).thenReturn(Future.failedFuture(
        // netty's message at production's 10s connect-timeout-seconds
        new ConnectTimeoutException("connection timed out after 10000 ms")
    ));

    var afterTimeout = refreshStatus(connectionState);

    assertEquals(ConnectedState.SUCCESS, healthy.ccloud().state());
    assertEquals(ConnectedState.SUCCESS, afterTimeout.ccloud().state());
  }

  @Test
  void refreshStatusShouldKeepLastStatusIfAuthStatusCheckCannotReachConfluentCloud()
      throws Throwable {
    // offline says nothing about the session, and signing in again couldn't work anyway
    var connectionState = spyCCloudConnectionState(true, true, true, true, false, false);
    var authContext = ((CCloudConnectionState) connectionState).getOauthContext();
    refreshStatus(connectionState);
    when(authContext.checkAuthenticationStatus(any()))
        .thenReturn(Future.failedFuture(new ConnectException("Connection refused")))
        .thenReturn(Future.failedFuture(new UnknownHostException("confluent.cloud")));

    var afterRefused = refreshStatus(connectionState);
    var afterDnsFailure = refreshStatus(connectionState);

    assertEquals(ConnectedState.SUCCESS, afterRefused.ccloud().state());
    assertEquals(ConnectedState.SUCCESS, afterDnsFailure.ccloud().state());
  }

  @Test
  void refreshStatusShouldReturnExpiredIfFirstAuthStatusCheckTimesOut() throws Throwable {
    var connectionState = spyCCloudConnectionState(true, true, true, true, false, false);
    var authContext = ((CCloudConnectionState) connectionState).getOauthContext();
    when(authContext.checkAuthenticationStatus(any()))
        .thenReturn(Future.failedFuture(new NoStackTraceTimeoutException(CHECK_JWT_TIMEOUT)));

    var status = refreshStatus(connectionState);

    assertEquals(ConnectedState.EXPIRED, status.ccloud().state());
  }

  @Test
  void refreshStatusShouldReturnExpiredIfAuthStatusCheckFailsWithoutTimeout() throws Throwable {
    var connectionState = spyCCloudConnectionState(true, true, true, true, false, false);
    var authContext = ((CCloudConnectionState) connectionState).getOauthContext();
    refreshStatus(connectionState);
    when(authContext.checkAuthenticationStatus(any()))
        .thenReturn(Future.failedFuture(new IllegalStateException("connection reset")));

    var status = refreshStatus(connectionState);

    assertEquals(ConnectedState.EXPIRED, status.ccloud().state());
  }

  @Test
  void refreshStatusShouldLeaveAQuotedQueryOutOfItsLogs() throws Throwable {
    var connectionState = spyCCloudConnectionState(true, true, true, true, false, false);
    var authContext = ((CCloudConnectionState) connectionState).getOauthContext();
    refreshStatus(connectionState);

    List<LogRecord> logged;
    try (var logs = LogCapture.of(CCloudConnectionState.class)) {
      // kept connected, then expired: both branches log the failure
      when(authContext.checkAuthenticationStatus(any())).thenReturn(Future.failedFuture(
          new NoStackTraceTimeoutException("timed out following /next?token=abc def")
      ));
      refreshStatus(connectionState);
      when(authContext.checkAuthenticationStatus(any())).thenReturn(Future.failedFuture(
          new IllegalArgumentException("Illegal character in query: /next?token=abc def")
      ));
      refreshStatus(connectionState);
      logged = logs.records();
    }
    // as the log handlers do
    logged.forEach(new RedactUrlsLogFilter()::isLoggable);

    assertEquals(2, logged.size());
    for (var record : logged) {
      assertFalse(LogCapture.message(record).contains("token="), LogCapture.message(record));
      for (var cause = record.getThrown(); cause != null; cause = cause.getCause()) {
        assertFalse(cause.toString().contains("token="), cause.toString());
      }
    }
  }

  @Test
  void getInternalIdReturnsTheOauthStateParameter() {
    var connectionState = (CCloudConnectionState) ConnectionStates.from(
        new ConnectionSpec("1", "foo", ConnectionType.CCLOUD),
        null
    );

    assertEquals(
        connectionState.getOauthContext().getOauthState(),
        connectionState.getInternalId());
  }

  private static ConnectionStatus refreshStatus(ConnectionState connectionState)
      throws Exception {
    return connectionState.refreshStatus()
        .toCompletionStage()
        .toCompletableFuture()
        .get(AWAIT_COMPLETION_TIMEOUT_SEC, TimeUnit.SECONDS);
  }

  @Test
  void shouldNotCheckJwtAgainWhileTheConnectionIsHealthy() throws Exception {
    var connectionState = signedInConnectionState(Future.succeededFuture(true));

    var first = awaitStatus(connectionState.refreshStatus());
    var second = awaitStatus(connectionState.refreshStatus());

    assertEquals(ConnectedState.SUCCESS, first.ccloud().state());
    assertEquals(ConnectedState.SUCCESS, second.ccloud().state());
    verify(connectionState.getOauthContext(), times(1)).checkAuthenticationStatus(any());
  }

  @Test
  void shouldCheckJwtAgainOnceTheHealthyCheckIsForgotten() throws Exception {
    var connectionState = signedInConnectionState(Future.succeededFuture(true));
    awaitStatus(connectionState.refreshStatus());

    // a proxied CCloud request was rejected, so the session may have been revoked
    connectionState.forgetHealthyCheck();
    awaitStatus(connectionState.refreshStatus());

    verify(connectionState.getOauthContext(), times(2)).checkAuthenticationStatus(any());
  }

  @Test
  void shouldUseTheLastHealthyCheckUntilTheIntervalEnds() throws Exception {
    // arrange
    var connectionState = signedInConnectionState(Future.succeededFuture(true));
    var start = Instant.now();
    doReturn(start).when(connectionState).now();
    awaitStatus(connectionState.refreshStatus());
    doReturn(start.plus(HEALTHY_INTERVAL).minusMillis(1)).when(connectionState).now();

    // act
    awaitStatus(connectionState.refreshStatus());

    // assert: the jitter only ever lengthens the interval
    verify(connectionState.getOauthContext(), times(1)).checkAuthenticationStatus(any());
  }

  @Test
  void shouldCheckJwtAgainOnceTheHealthyIntervalHasPassed() throws Exception {
    // arrange
    var connectionState = signedInConnectionState(Future.succeededFuture(true));
    var start = Instant.now();
    doReturn(start).when(connectionState).now();
    awaitStatus(connectionState.refreshStatus());
    doReturn(start.plus(WELL_PAST_THE_INTERVAL)).when(connectionState).now();

    // act
    awaitStatus(connectionState.refreshStatus());

    // assert
    verify(connectionState.getOauthContext(), times(2)).checkAuthenticationStatus(any());
  }

  @Test
  void shouldCountTheHealthyIntervalFromWhenTheCheckWasSent() throws Exception {
    // arrange: a check sent at the start that answers 20s later (the request timeout), so an
    // interval counted from the answer would still be running at the longest interval
    var slowCheck = Promise.<Boolean>promise();
    var connectionState = signedInConnectionState(slowCheck.future());
    var start = Instant.now();
    doReturn(start).when(connectionState).now();
    var firstRefresh = connectionState.refreshStatus();
    doReturn(start.plusSeconds(20)).when(connectionState).now();
    slowCheck.complete(true);
    awaitStatus(firstRefresh);
    var longestInterval = Duration.ofMillis(Math.round(
        HEALTHY_INTERVAL.toMillis() * (1 + CCloudConnectionState.CHECK_JWT_JITTER_FACTOR)
    ));
    doReturn(start.plus(longestInterval)).when(connectionState).now();

    // act
    awaitStatus(connectionState.refreshStatus());

    // assert
    verify(connectionState.getOauthContext(), times(2)).checkAuthenticationStatus(any());
  }

  @Test
  void shouldKeepTheStatusButCheckAgainAfterACheckJwtTimesOut() throws Exception {
    // arrange
    var connectionState = signedInConnectionState(Future.succeededFuture(true));
    var start = Instant.now();
    doReturn(start).when(connectionState).now();
    var healthy = awaitStatus(connectionState.refreshStatus());
    when(connectionState.getOauthContext().checkAuthenticationStatus(any())).thenReturn(
        Future.failedFuture(new NoStackTraceTimeoutException(CHECK_JWT_TIMEOUT)),
        Future.succeededFuture(true)
    );
    doReturn(start.plus(WELL_PAST_THE_INTERVAL)).when(connectionState).now();

    // act
    var afterTimeout = awaitStatus(connectionState.refreshStatus());
    awaitStatus(connectionState.refreshStatus());

    // assert: a timeout isn't cached as healthy, so the next refresh checks again (healthy,
    // timed out, then checked again)
    assertEquals(healthy, afterTimeout);
    verify(connectionState.getOauthContext(), times(3)).checkAuthenticationStatus(any());
  }

  @Test
  void shouldCheckJwtAgainOnceTheControlPlaneTokenExpires() throws Exception {
    // arrange: a healthy check for a token that expires before the healthy interval ends
    var connectionState = signedInConnectionState(Future.succeededFuture(true));
    var start = Instant.now();
    var expiresAt = start.plus(HEALTHY_INTERVAL.dividedBy(2));
    when(connectionState.getOauthContext().getControlPlaneToken())
        .thenReturn(new Token("control-plane-token", expiresAt));
    doReturn(start).when(connectionState).now();
    awaitStatus(connectionState.refreshStatus());
    doReturn(expiresAt).when(connectionState).now();

    // act
    awaitStatus(connectionState.refreshStatus());

    // assert: the cached result is still inside its interval, but the token has expired
    verify(connectionState.getOauthContext(), times(2)).checkAuthenticationStatus(any());
  }

  @Test
  void shouldKeepCheckingAfterAHealthyConnectionExpires() throws Exception {
    // arrange: healthy, then the interval passes and the session is gone
    var connectionState = signedInConnectionState(Future.succeededFuture(true));
    var start = Instant.now();
    doReturn(start).when(connectionState).now();
    awaitStatus(connectionState.refreshStatus());
    var later = start.plus(WELL_PAST_THE_INTERVAL);
    doReturn(later).when(connectionState).now();
    when(connectionState.getOauthContext().checkAuthenticationStatus(any()))
        .thenReturn(Future.succeededFuture(false));

    // act
    var expired = awaitStatus(connectionState.refreshStatus());
    awaitStatus(connectionState.refreshStatus());

    // assert: healthy, then expired on both later refreshes
    assertEquals(ConnectedState.EXPIRED, expired.ccloud().state());
    verify(connectionState.getOauthContext(), times(3)).checkAuthenticationStatus(any());
  }

  @Test
  void shouldSendTheCheckWithTheTokenItIsKeyedBy() throws Exception {
    var connectionState = signedInConnectionState(Future.succeededFuture(true));
    var token = connectionState.getOauthContext().getControlPlaneToken();

    awaitStatus(connectionState.refreshStatus());

    verify(connectionState.getOauthContext()).checkAuthenticationStatus(token);
  }

  @Test
  void refreshStatusShouldKeepLastStatusIfTheCheckRejectsATokenReplacedWhileItRan()
      throws Exception {
    // arrange: healthy, then a check for a refreshed token that's still running when the token
    // changes again
    var connectionState = signedInConnectionState(Future.succeededFuture(true));
    var authContext = connectionState.getOauthContext();
    var healthy = awaitStatus(connectionState.refreshStatus());
    var expiresAt = Instant.now().plusSeconds(300);
    Promise<Boolean> check = Promise.promise();
    var refreshedOnce = new Token("refreshed-once", expiresAt);
    when(authContext.getControlPlaneToken()).thenReturn(refreshedOnce);
    when(authContext.checkAuthenticationStatus(any())).thenReturn(check.future());
    var pending = connectionState.refreshStatus();
    verify(authContext, timeout(1_000)).checkAuthenticationStatus(refreshedOnce);
    when(authContext.getControlPlaneToken()).thenReturn(new Token("refreshed-twice", expiresAt));

    // act
    check.complete(false);

    // assert
    assertEquals(ConnectedState.SUCCESS, healthy.ccloud().state());
    assertEquals(ConnectedState.SUCCESS, awaitStatus(pending).ccloud().state());
  }

  @Test
  void shouldTreatACheckJwtThatThrowsAsExpired() throws Exception {
    // arrange
    var connectionState = signedInConnectionState(Future.succeededFuture(true));
    when(connectionState.getOauthContext().checkAuthenticationStatus(any()))
        .thenThrow(new IllegalStateException("boom"));

    // act
    var status = awaitStatus(connectionState.refreshStatus());

    // assert: and the next refresh can still check
    assertEquals(ConnectedState.EXPIRED, status.ccloud().state());
    awaitStatus(connectionState.refreshStatus());
    verify(connectionState.getOauthContext(), times(2)).checkAuthenticationStatus(any());
  }

  @Test
  void shouldNotJoinACheckJwtForAnOlderToken() throws Exception {
    // arrange: a check for the first token that never finishes
    Promise<Boolean> hung = Promise.promise();
    var connectionState = signedInConnectionState(hung.future());
    connectionState.refreshStatus();
    when(connectionState.getOauthContext().getControlPlaneToken())
        .thenReturn(new Token("signed-in-again", Instant.now().plusSeconds(300)));
    when(connectionState.getOauthContext().checkAuthenticationStatus(any()))
        .thenReturn(Future.succeededFuture(true));

    // act
    var status = awaitStatus(connectionState.refreshStatus());

    // assert
    assertEquals(ConnectedState.SUCCESS, status.ccloud().state());
  }

  @Test
  void shouldNotLetAnOlderTokensCheckReplaceANewerHealthyResult() throws Exception {
    // arrange: a slow check for the first token, then a healthy one for a newer token
    Promise<Boolean> slow = Promise.promise();
    var connectionState = signedInConnectionState(slow.future());
    connectionState.refreshStatus();
    when(connectionState.getOauthContext().getControlPlaneToken())
        .thenReturn(new Token("refreshed", Instant.now().plusSeconds(300)));
    when(connectionState.getOauthContext().checkAuthenticationStatus(any()))
        .thenReturn(Future.succeededFuture(true));
    awaitStatus(connectionState.refreshStatus());

    // act: the older token's check fails late, then the next refresh comes
    slow.fail(new IllegalStateException("older token rejected"));
    awaitStatus(connectionState.refreshStatus());

    // assert: the newer token's healthy result is still reused
    verify(connectionState.getOauthContext(), times(2)).checkAuthenticationStatus(any());
  }

  @Test
  void shouldCheckJwtEveryTickWhileTheConnectionIsExpired() throws Exception {
    var connectionState = signedInConnectionState(Future.succeededFuture(false));

    awaitStatus(connectionState.refreshStatus());
    awaitStatus(connectionState.refreshStatus());

    verify(connectionState.getOauthContext(), times(2)).checkAuthenticationStatus(any());
  }

  @Test
  void shouldCheckJwtAgainWhenTheControlPlaneTokenChanges() throws Exception {
    var connectionState = signedInConnectionState(Future.succeededFuture(true));
    awaitStatus(connectionState.refreshStatus());

    when(connectionState.getOauthContext().getControlPlaneToken())
        .thenReturn(new Token("refreshed-control-plane-token", Instant.now().plusSeconds(300)));
    awaitStatus(connectionState.refreshStatus());

    verify(connectionState.getOauthContext(), times(2)).checkAuthenticationStatus(any());
  }

  @Test
  void shouldJoinACheckJwtThatIsStillRunning() throws Exception {
    Promise<Boolean> stillRunning = Promise.promise();
    var connectionState = signedInConnectionState(stillRunning.future());

    var first = connectionState.refreshStatus();
    var second = connectionState.refreshStatus();
    stillRunning.complete(true);

    assertEquals(ConnectedState.SUCCESS, awaitStatus(first).ccloud().state());
    assertEquals(ConnectedState.SUCCESS, awaitStatus(second).ccloud().state());
    verify(connectionState.getOauthContext(), times(1)).checkAuthenticationStatus(any());
  }

  @Test
  void shouldKeepTheStatusForEveryRefreshThatJoinedACheckThatTimedOut() throws Exception {
    // arrange: a healthy connection whose next check can't connect in time
    var connectionState = signedInConnectionState(Future.succeededFuture(true));
    var start = Instant.now();
    doReturn(start).when(connectionState).now();
    var healthy = awaitStatus(connectionState.refreshStatus());
    Promise<Boolean> stillConnecting = Promise.promise();
    when(connectionState.getOauthContext().checkAuthenticationStatus(any()))
        .thenReturn(stillConnecting.future());
    doReturn(start.plus(WELL_PAST_THE_INTERVAL)).when(connectionState).now();

    // act
    var first = connectionState.refreshStatus();
    var second = connectionState.refreshStatus();
    stillConnecting.fail(new ConnectTimeoutException("connection timed out after 10000 ms"));

    // assert
    assertEquals(healthy, awaitStatus(first));
    assertEquals(healthy, awaitStatus(second));
    verify(connectionState.getOauthContext(), times(2)).checkAuthenticationStatus(any());
  }

  /**
   * A connection with all three tokens, valid for the next 5 minutes, whose {@code check_jwt}
   * returns {@code checkResult}.
   */
  private CCloudConnectionState signedInConnectionState(Future<Boolean> checkResult)
      throws NoSuchFieldException, IllegalAccessException {
    var connectionState = spy(CCloudConnectionState.class);
    connectionState.setSpec(new ConnectionSpec("1", "foo", ConnectionType.CCLOUD));
    var authContext = mock(CCloudOAuthContext.class);
    var expiresAt = Instant.now().plusSeconds(300);
    when(authContext.checkAuthenticationStatus(any())).thenReturn(checkResult);
    when(authContext.getRefreshToken()).thenReturn(new Token("refresh-token", expiresAt));
    when(authContext.getControlPlaneToken())
        .thenReturn(new Token("control-plane-token", expiresAt));
    when(authContext.getDataPlaneToken()).thenReturn(new Token("data-plane-token", expiresAt));
    var field = CCloudConnectionState.class.getDeclaredField("oauthContext");
    field.setAccessible(true);
    field.set(connectionState, authContext);
    // the test profile turns the interval off; these tests need the production behavior
    doReturn(HEALTHY_INTERVAL).when(connectionState).checkJwtHealthyInterval();
    return connectionState;
  }

  private static ConnectionStatus awaitStatus(Future<ConnectionStatus> status) throws Exception {
    return status.toCompletionStage().toCompletableFuture()
        .get(AWAIT_COMPLETION_TIMEOUT_SEC, TimeUnit.SECONDS);
  }

  ConnectionState spyCCloudConnectionState(
      boolean authenticationStatus,
      boolean withRefreshToken,
      boolean withControlPlaneToken,
      boolean withDataPlaneToken,
      boolean withNonTransientError,
      boolean withReachedEndOfLifetime
  ) throws NoSuchFieldException, IllegalAccessException {

    var connectionState = spy(CCloudConnectionState.class);
    connectionState.setSpec(new ConnectionSpec("1", "foo", ConnectionType.CCLOUD));

    var authContext = mock(CCloudOAuthContext.class);
    when(authContext.checkAuthenticationStatus(any()))
        .thenReturn(Future.succeededFuture(authenticationStatus));
    if (withRefreshToken) {
      when(authContext.getRefreshToken())
          .thenReturn(new Token("refresh-token", Instant.now()));
    }
    if (withControlPlaneToken) {
      when(authContext.getControlPlaneToken())
          .thenReturn(new Token("control-plane-token", Instant.now()));
    }
    if (withDataPlaneToken) {
      when(authContext.getDataPlaneToken())
          .thenReturn(new Token("data-plane-token", Instant.now()));
    }
    if (withNonTransientError) {
      when(authContext.hasNonTransientError()).thenReturn(true);
    }
    if (withReachedEndOfLifetime) {
      when(authContext.hasReachedEndOfLifetime()).thenReturn(true);
    }

    // Inject mocked CCloudOAuthContext into connection state via reflection
    var tokenField = connectionState.getClass().getDeclaredField("oauthContext");
    tokenField.setAccessible(true);
    tokenField.set(connectionState, authContext);

    return connectionState;
  }
}
