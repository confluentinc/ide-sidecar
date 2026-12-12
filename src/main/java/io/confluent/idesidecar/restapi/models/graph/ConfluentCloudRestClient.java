package io.confluent.idesidecar.restapi.models.graph;

import io.confluent.idesidecar.restapi.connections.CCloudConnectionState;
import io.confluent.idesidecar.restapi.exceptions.ConnectionNotFoundException;
import io.confluent.idesidecar.restapi.exceptions.TooManyRequestsException;
import io.confluent.idesidecar.restapi.util.CCloudApiRateLimiter;
import io.confluent.idesidecar.restapi.util.CCloudHttpRetryPolicy;
import io.confluent.idesidecar.restapi.util.RateLimitState;
import io.confluent.idesidecar.restapi.util.UriUtil;
import io.quarkus.logging.Log;
import io.quarkus.runtime.annotations.RegisterForReflection;
import io.smallrye.mutiny.Uni;
import io.vertx.core.MultiMap;
import io.vertx.ext.web.client.HttpResponse;
import jakarta.inject.Inject;
import java.time.Instant;
import java.util.function.Function;

/**
 * Base REST client for CCloud API calls. Adds CCloud-specific auth headers and the
 * adaptive rate-limit + 429 retry behavior. The rest of the request pipeline lives on
 * {@link ConfluentRestClient}; non-CCloud subclasses inherit none of the machinery here.
 */
@RegisterForReflection
public abstract class ConfluentCloudRestClient extends ConfluentRestClient {

  @Inject
  CCloudApiRateLimiter rateLimiter;

  @Inject
  CCloudHttpRetryPolicy retryPolicy;

  @Override
  protected MultiMap headersFor(String connectionId) throws ConnectionNotFoundException {
    var connectionState = connections.getConnectionState(connectionId);
    if (connectionState instanceof CCloudConnectionState cCloudConnectionState) {
      return cCloudConnectionState
          .getOauthContext()
          .getControlPlaneAuthenticationHeaders();
    } else {
      throw new ConnectionNotFoundException(
          String.format("Connection with ID=%s is not a CCloud connection.", connectionId));
    }
  }

  /**
   * Wrap each outbound request with CCloud's adaptive rate-limit permit acquisition and 429
   * retry. {@code attempt} produces the inner uni (send + checkResponse + parse +
   * onResponseReceived) fresh on each subscribe so retries get a new send rather than a replayed
   * CompletionStage, and each request ends by the retry budget's deadline. Each attempt runs under
   * its own rate-limiter permit, and 429s are retried per {@link CCloudHttpRetryPolicy}, which
   * waits out {@code Retry-After} and logs at ERROR when it gives up.
   */
  @Override
  protected <T> Uni<T> wrapRequest(String url, Function<Instant, Uni<T>> attempt) {
    return wrapRequest(url, null, attempt);
  }

  /**
   * Like {@link #wrapRequest(String, Function)}, with the retry budget starting at
   * {@code startedAt}.
   */
  @Override
  protected <T> Uni<T> wrapRequest(
      String url,
      Instant startedAt,
      Function<Instant, Uni<T>> attempt
  ) {
    return retryPolicy.applyRetry(
        url,
        startedAt,
        endBy -> rateLimiter.withPermit(url, () -> attempt.apply(endBy))
    );
  }

  /**
   * Feed the {@code X-RateLimit-*} response headers into the limiter so subsequent acquires can
   * pace against the observed window. Called after a successful parse (see {@code listItems}
   * ordering). The permit itself is released by {@code withPermit} when the attempt ends.
   */
  @Override
  protected void onResponseReceived(String url, HttpResponse<?> response) {
    rateLimiter.recordResponse(url, response);
  }

  /**
   * Handle 429 responses before delegating non-429 errors to the base. On 429 we record the
   * exhausted state (stores reset-window info), log with full header detail,
   * and throw {@link TooManyRequestsException} so {@link #wrapRequest}'s retry chain fires.
   */
  @Override
  protected void checkResponse(HttpResponse<?> response, String url) {
    if (response.statusCode() == 429) {
      rateLimiter.recordRateLimitedResponse(url, response);
      int retryAfter = RateLimitState.parseRetryAfterHeader(response);
      Log.warnf(
          "Rate limited by %s (retry-after: %ds, X-RateLimit-Limit=%s, Remaining=%s, Reset=%s)",
          UriUtil.withoutQuery(url), retryAfter,
          response.getHeader(RateLimitState.HEADER_LIMIT),
          response.getHeader(RateLimitState.HEADER_REMAINING),
          response.getHeader(RateLimitState.HEADER_RESET)
      );
      throw new TooManyRequestsException(url, retryAfter);
    }
    super.checkResponse(response, url);
  }
}
