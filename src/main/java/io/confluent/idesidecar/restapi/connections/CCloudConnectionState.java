package io.confluent.idesidecar.restapi.connections;

import static io.confluent.idesidecar.restapi.util.RequestHeadersConstants.TARGET_SR_CLUSTER_HEADER;

import io.confluent.idesidecar.restapi.auth.AuthErrors;
import io.confluent.idesidecar.restapi.auth.CCloudOAuthContext;
import io.confluent.idesidecar.restapi.auth.SessionCheckSupersededException;
import io.confluent.idesidecar.restapi.auth.Token;
import io.confluent.idesidecar.restapi.exceptions.TooManyRequestsException;
import io.confluent.idesidecar.restapi.exceptions.TransientServerErrorException;
import io.confluent.idesidecar.restapi.models.ConnectionMetadata;
import io.confluent.idesidecar.restapi.models.ConnectionSpec;
import io.confluent.idesidecar.restapi.models.ConnectionSpec.ConnectionType;
import io.confluent.idesidecar.restapi.models.ConnectionStatus;
import io.confluent.idesidecar.restapi.models.ConnectionStatus.CCloudStatus;
import io.confluent.idesidecar.restapi.models.ConnectionStatus.ConnectedState;
import io.confluent.idesidecar.restapi.models.ConnectionStatusBuilder;
import io.confluent.idesidecar.restapi.resources.ConnectionsResource;
import io.confluent.idesidecar.restapi.util.ExceptionUtil;
import io.quarkus.logging.Log;
import io.smallrye.common.constraint.NotNull;
import io.smallrye.common.constraint.Nullable;
import io.vertx.core.Future;
import io.vertx.core.MultiMap;
import io.vertx.core.Promise;
import io.vertx.core.http.HttpHeaders;
import java.net.ConnectException;
import java.net.UnknownHostException;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicReference;
import org.eclipse.microprofile.config.ConfigProvider;

/**
 * Implementation of the connection state for Confluent Cloud ({@link ConnectionType#CCLOUD}).
 */
public class CCloudConnectionState extends ConnectionState {

  static final ConnectionStatus INITIAL_STATUS = new ConnectionStatus(
      new CCloudStatus(
          ConnectedState.NONE,
          null,
          null,
          null
      ),
      null,
      null
  );

  /**
   * How long a successful {@code check_jwt} is trusted before it's sent again, while the
   * connection stays healthy. Up to {@link #CHECK_JWT_JITTER_FACTOR} more is added at random, so
   * connections don't all check at once.
   */
  static final Duration CHECK_JWT_HEALTHY_INTERVAL = Duration.ofSeconds(
      ConfigProvider.getConfig().getValue(
          "ide-sidecar.connections.ccloud.check-jwt.healthy-interval-seconds", Long.class
      ));

  static final double CHECK_JWT_JITTER_FACTOR = ConfigProvider.getConfig().getValue(
      "ide-sidecar.connections.ccloud.check-jwt.jitter-factor", Double.class
  );

  private final CCloudOAuthContext oauthContext = new CCloudOAuthContext();

  /**
   * The checks of one session that failed in a row, so the run logs at ERROR only when it starts
   * or expires the connection.
   */
  private record FailedChecks(Token session, int count) {
  }

  // the current run, or null; a new token (a sign-in or a refresh) starts a new run, and only a
  // check CCloud accepts ends one
  private final AtomicReference<FailedChecks> failedChecks = new AtomicReference<>();

  /**
   * The last {@code check_jwt} that found the connection healthy, or null.
   */
  private final AtomicReference<HealthyCheck> lastHealthyCheck = new AtomicReference<>();

  /**
   * Guards {@link #runningCheck} and {@link #lastHealthyCheck} together.
   */
  private final Object checkLock = new Object();

  /**
   * The {@code check_jwt} running for this connection, or null.
   */
  private final AtomicReference<RunningCheck> runningCheck = new AtomicReference<>();

  CCloudConnectionState() {
    super(null, null);
  }

  CCloudConnectionState(
      @NotNull ConnectionSpec spec,
      @Nullable StateChangedListener listener
  ) {
    super(spec, listener);
  }

  @Override
  protected ConnectionStatus getInitialStatus() {
    return INITIAL_STATUS;
  }

  /**
   * For connections of type {@link ConnectionType#CCLOUD}, the status is determined as follows:
   * <ul>
   *   <li>
   *     {@link ConnectedState#NONE}, if the connection does not hold all three tokens,
   *     i.e., if the user has not yet authenticated with CCloud.
   *   </li>
   *   <li>
   *     {@link ConnectedState#SUCCESS}, if the connection holds all tokens and if it can perform
   *     API requests against the CCloud API. In this case, it also provides the time at which
   *     the user must re-authenticate with CCloud.
   *   </li>
   *   <li>
   *     {@link ConnectedState#EXPIRED}, if the connection holds all tokens but cannot perform API
   *     requests against the CCloud API. A check that times out, or can't connect in time, keeps a
   *     previous {@link ConnectedState#SUCCESS} instead, since that says nothing about the session.
   *   </li>
   *   <li>
   *     {@link ConnectedState#FAILED}, if the connection experienced a non-transient error
   *     from which it cannot recover.
   *   </li>
   * </ul>
   *
   * @return status of connection
   */
  @Override
  protected Future<ConnectionStatus> doRefreshStatus() {
    var missingTokens = new HashSet<String>();
    if (oauthContext.getRefreshToken() == null) {
      missingTokens.add("Refresh token");
    }
    if (oauthContext.getControlPlaneToken() == null) {
      missingTokens.add("Control plane token");
    }
    if (oauthContext.getDataPlaneToken() == null) {
      missingTokens.add("Data plane token");
    }

    if (!missingTokens.isEmpty()) {
      Log.infof(
          "Authentication flow for connection with ID=%s seems to be not completed because "
              + "it does not hold the following tokens: %s.",
          getId(),
          String.join(", ", missingTokens));

      return getInitialStatusWithErrors(getAuthErrors(oauthContext));
    } else if (oauthContext.hasNonTransientError()) {
      return Future.succeededFuture(
          ConnectionStatusBuilder
              .builder()
              .ccloud(
                  new CCloudStatus(
                      ConnectedState.FAILED,
                      null,
                      null,
                      getAuthErrors(oauthContext)
                  )
              )
              .build()
      );
    } else if (oauthContext.hasReachedEndOfLifetime()) {
      return Future.succeededFuture(
          ConnectionStatusBuilder
              .builder()
              .ccloud(INITIAL_STATUS.ccloud())
              .build()
      );
    } else {
      var lastStatus = getStatus();
      return checkAuthenticationStatus()
          .map(canAuthenticateWithConfluentCloud -> {
            if (!canAuthenticateWithConfluentCloud) {
              return expiredStatus();
            }
            // Need to re-read errors which might have been updated during the auth status check
            var errors = getAuthErrors(oauthContext);
            // Generate the updated status
            var user = oauthContext.getUser();
            var status = ConnectionStatusBuilder
                .builder()
                .ccloud(
                    new CCloudStatus(
                        ConnectedState.SUCCESS,
                        oauthContext.getEndOfLifetime(),
                        user != null ? user.asUserInfo() : null,
                        errors
                    )
                ).build();
            var failed = failedChecks.getAndSet(null);
            if (failed != null
                && Objects.equals(failed.session(), oauthContext.getControlPlaneToken())) {
              Log.infof(
                  "Checked the CCloud session of connection ID=%s after %d failed %s",
                  getId(), failed.count(), failed.count() == 1 ? "check" : "checks");
            }
            return status;
          })
          .recover(failure -> {
            if (failure instanceof SessionCheckSupersededException
                && lastStatus != null && lastStatus.ccloud() != null) {
              // a sign-in or refresh replaced the token mid-check, and its own checks report on
              // the new session
              Log.debugf("CCloud session check of connection ID=%s: %s", getId(),
                  failure.getMessage());
              return Future.succeededFuture(withCurrentErrors(lastStatus));
            }
            if (failure instanceof StaleCheckException
                && lastStatus != null && lastStatus.ccloud() != null) {
              Log.info(failure.getMessage());
              return Future.succeededFuture(withCurrentErrors(lastStatus));
            }
            // a check that stalled, couldn't reach CCloud, was rate limited, or got a server
            // error says nothing about the session, so don't report a healthy connection as
            // expired because of it
            if (saysNothingAboutTheSession(failure) && isConnected(lastStatus)) {
              var inARow = countFailedCheck();
              if (inARow == 1) {
                Log.errorf(
                    failure,
                    "Couldn't check the CCloud session of connection ID=%s; keeping it"
                        + " connected: %s",
                    getId(),
                    failure.getMessage());
              } else {
                Log.debugf(
                    "Couldn't check the CCloud session of connection ID=%s (%d in a row); keeping"
                        + " it connected: %s",
                    getId(), inARow, failure.getMessage());
              }
              return Future.succeededFuture(withCurrentErrors(lastStatus));
            }
            // Consider token as invalid if any other exception is thrown while we check the status
            var inARow = countFailedCheck();
            if (inARow == 1 || isConnected(lastStatus)) {
              Log.errorf(
                  failure,
                  "Couldn't check the CCloud session of connection ID=%s: %s",
                  getId(),
                  failure.getMessage());
            } else {
              Log.debugf(
                  "Couldn't check the CCloud session of connection ID=%s (%d in a row): %s",
                  getId(), inARow, failure.getMessage());
            }
            return Future.succeededFuture(expiredStatus());
          });
    }
  }

  /**
   * Count a failed check in the current session's run, and return how many it has failed in a row.
   */
  private int countFailedCheck() {
    var session = oauthContext.getControlPlaneToken();
    return failedChecks.updateAndGet(run ->
        run != null && Objects.equals(run.session(), session)
            ? new FailedChecks(session, run.count() + 1)
            : new FailedChecks(session, 1)
    ).count();
  }

  private ConnectionStatus expiredStatus() {
    // Need to re-read errors which might have been updated during the auth status check
    return ConnectionStatusBuilder
        .builder()
        .ccloud(
            new CCloudStatus(
                ConnectedState.EXPIRED,
                null,
                null,
                getAuthErrors(oauthContext)
            )
        ).build();
  }

  /**
   * {@code status}, with the auth errors as they are now, so the error from a check that didn't
   * change the status still shows.
   */
  private ConnectionStatus withCurrentErrors(ConnectionStatus status) {
    var ccloud = status.ccloud();
    return ConnectionStatusBuilder
        .builder()
        .ccloud(
            new CCloudStatus(
                ccloud.state(),
                ccloud.requiresAuthenticationAt(),
                ccloud.user(),
                getAuthErrors(oauthContext)
            )
        ).build();
  }

  private static boolean saysNothingAboutTheSession(Throwable failure) {
    return ExceptionUtil.isTimeout(failure)
        || ExceptionUtil.findCause(failure, ConnectException.class) != null
        || ExceptionUtil.findCause(failure, UnknownHostException.class) != null
        || ExceptionUtil.findCause(failure, TooManyRequestsException.class) != null
        || ExceptionUtil.findCause(failure, TransientServerErrorException.class) != null;
  }

  private static boolean isConnected(ConnectionStatus status) {
    return status != null
        && status.ccloud() != null
        && status.ccloud().state() == ConnectedState.SUCCESS;
  }

  /**
   * Whether the connection can make CCloud API requests. Sends {@code check_jwt} at most once per
   * healthy interval while the connection stays healthy with the same control-plane token, and
   * every time otherwise. A status refresh that comes while a check is running joins it.
   */
  private Future<Boolean> checkAuthenticationStatus() {
    var now = now();
    Promise<Boolean> promise = Promise.promise();
    Token token;
    RunningCheck mine;
    // under one lock with recording a result, so a check can't start between another check
    // freeing the slot and recording what it found; the token is read here too, so a refresh
    // that paused can't key its check by a token a newer sign-in already replaced
    synchronized (checkLock) {
      token = oauthContext.getControlPlaneToken();
      var tokenValue = token != null ? token.token() : null;
      mine = new RunningCheck(tokenValue, promise.future());
      var healthy = lastHealthyCheck.get();
      if (healthy != null
          && token != null
          && Objects.equals(healthy.controlPlaneToken(), mine.controlPlaneToken())
          && now.isBefore(healthy.nextCheckAt())
          && token.expiresAt().isAfter(now)) {
        return Future.succeededFuture(true);
      }
      var running = runningCheck.get();
      if (running != null
          && Objects.equals(running.controlPlaneToken(), mine.controlPlaneToken())) {
        return running.future();
      }
      // a check for an older token (say, before a new sign-in) can't answer for this one
      runningCheck.set(mine);
    }
    Future<Boolean> check;
    try {
      // a failure reaches every caller that joined, so each can tell a timeout from a rejection
      check = oauthContext.checkAuthenticationStatus(token);
    } catch (RuntimeException e) {
      finishCheck(mine, null);
      Log.errorf(e, "Couldn't check the CCloud session of connection %s", getId());
      // fail, so a caller that joined sees the cause, as with any other failed check
      promise.fail(e);
      return promise.future();
    }
    var jitter = 1 + CHECK_JWT_JITTER_FACTOR * ThreadLocalRandom.current().nextDouble();
    check.onComplete(result -> {
      var isHealthy = result.succeeded() && Boolean.TRUE.equals(result.result());
      // counted from when the check was sent, so a slow answer doesn't stretch the interval
      finishCheck(mine, isHealthy
          ? new HealthyCheck(
              mine.controlPlaneToken(),
              now.plusMillis(Math.round(checkJwtHealthyInterval().toMillis() * jitter))
          )
          : null);
      var current = oauthContext.getControlPlaneToken();
      if (!isHealthy && !Objects.equals(
          current != null ? current.token() : null, mine.controlPlaneToken())) {
        promise.fail(new StaleCheckException(getId()));
        return;
      }
      promise.handle(result);
    });
    return promise.future();
  }

  /**
   * Drop the last healthy {@code check_jwt} result, so the next status refresh checks again; for
   * when CCloud rejected a request, since the session may have been revoked.
   */
  public void forgetHealthyCheck() {
    synchronized (checkLock) {
      lastHealthyCheck.set(null);
    }
  }

  /**
   * Free the slot {@code check} holds and record its result, unless a check for a newer token
   * replaced it, whose result is the one to keep.
   */
  private void finishCheck(RunningCheck check, HealthyCheck healthy) {
    synchronized (checkLock) {
      if (runningCheck.get() == check) {
        runningCheck.set(null);
        lastHealthyCheck.set(healthy);
      }
    }
  }

  /**
   * How long a healthy {@code check_jwt} result is reused, read through a method so tests can
   * control it.
   */
  Duration checkJwtHealthyInterval() {
    return CHECK_JWT_HEALTHY_INTERVAL;
  }

  /**
   * The current time, read through a method so tests can control it.
   */
  Instant now() {
    return Instant.now();
  }

  /**
   * A {@code check_jwt} that found the connection healthy with the given control-plane token, and
   * when to check again.
   */
  private record HealthyCheck(String controlPlaneToken, Instant nextCheckAt) {

  }

  /**
   * A failed or rejected check for a token the connection has since replaced, which says nothing
   * about its session.
   */
  private static final class StaleCheckException extends RuntimeException {

    StaleCheckException(String connectionId) {
      super(("Ignoring a CCloud session check for connection ID=%s: its token was replaced while "
          + "it ran").formatted(connectionId), null, false, false);
    }
  }

  /**
   * The {@code check_jwt} running for the given control-plane token.
   */
  private record RunningCheck(String controlPlaneToken, Future<Boolean> future) {

  }

  /**
   * Returns metadata for connections of type {@link ConnectionType#CCLOUD}. The metadata hold the
   * sign-in URI that must be opened by the extension when starting the OAuth authentication flow.
   *
   * @return connection metadata with sign-in URI
   */
  @Override
  public ConnectionMetadata getConnectionMetadata() {
    return ConnectionMetadata.from(
        oauthContext.getSignInUri(),
        ConnectionsResource.API_RESOURCE_PATH,
        spec.id());
  }

  /**
   * Return the {@link CCloudOAuthContext}'s OAuth state parameter as internal id so that the
   * callback endpoint, available at <code>/gateway/v1/callback-vscode-docs</code>, can use the
   * state parameter to look up the {@link CCloudConnectionState}.
   *
   * @return the oauthContext's state parameter
   */
  @Override
  public String getInternalId() {
    return oauthContext.getOauthState();
  }

  @Override
  public MultiMap getKafkaAuthenticationHeaders() {
    return getOauthContext().getDataPlaneAuthenticationHeaders();
  }

  @Override
  public MultiMap getSchemaRegistryAuthenticationHeaders(String clusterId) {
    var headers = HttpHeaders.headers();
    getOauthContext()
        .getDataPlaneAuthenticationHeaders()
        .forEach(headers::add);
    headers.add(TARGET_SR_CLUSTER_HEADER, clusterId);
    return headers;
  }

  public CCloudOAuthContext getOauthContext() {
    return oauthContext;
  }

  private Future<ConnectionStatus> getInitialStatusWithErrors(AuthErrors errors) {
    return Future.succeededFuture(
        ConnectionStatusBuilder
            .builder()
            .ccloud(
                new CCloudStatus(
                    ConnectedState.NONE,
                    null,
                    null,
                    errors
                )
            ).build()
    );
  }

  private AuthErrors getAuthErrors(CCloudOAuthContext authContext) {
    if (authContext.getErrors() != null && authContext.getErrors().hasErrors()) {
      return authContext.getErrors();
    } else {
      return null;
    }
  }
}
