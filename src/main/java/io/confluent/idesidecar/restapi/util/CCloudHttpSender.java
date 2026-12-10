package io.confluent.idesidecar.restapi.util;

import io.confluent.idesidecar.restapi.exceptions.TooManyRequestsException;
import io.quarkus.arc.Unremovable;
import io.quarkus.logging.Log;
import io.quarkus.runtime.annotations.RegisterForReflection;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.buffer.Buffer;
import io.vertx.ext.web.client.HttpResponse;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.time.Duration;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

/**
 * Sends Future-based CCloud HTTP requests through the shared {@link CCloudApiRateLimiter} and
 * {@link CCloudHttpRetryPolicy}.
 *
 * <p>Each attempt runs under its own rate-limiter permit ({@link CCloudApiRateLimiter#withPermit}),
 * and the sender is invoked fresh on each attempt so a retry re-sends rather than replaying a
 * completed {@code CompletionStage}. A 429 records the bucket's exhausted state and throws
 * {@link TooManyRequestsException} so the retry policy can wait out {@code Retry-After}; any
 * other response records its {@code X-RateLimit-*} headers.
 */
@ApplicationScoped
@Unremovable
@RegisterForReflection
public class CCloudHttpSender {

  @Inject
  CCloudApiRateLimiter rateLimiter;

  @Inject
  CCloudHttpRetryPolicy retryPolicy;

  /**
   * Send a request through the rate limiter and retry policy, bridging Future through Mutiny
   * and back so the outbound API stays Future-shaped for callers.
   */
  public Future<HttpResponse<Buffer>> send(
      String url,
      Supplier<Future<HttpResponse<Buffer>>> sender) {
    Promise<HttpResponse<Buffer>> promise = Promise.promise();
    // through a method: retryPolicy is a CDI client proxy, which only delegates method calls
    // https://github.com/quarkusio/quarkus/blob/3.27.0/docs/src/main/asciidoc/cdi.adoc?plain=1#L228
    var budget = retryPolicy.budget();
    // a request already sent runs to its own timeout, but one that would wait past the budget
    // for a permit isn't sent at all
    retryPolicy.applyRetryWithoutCutoff(url, (sendBy, lastFailure) ->
        rateLimiter.withPermit(
            url,
            sendBy,
            () -> notSent(url, budget, lastFailure.get()),
            () -> {
              // record the response inside the attempt, so the bucket's state is updated before
              // the permit is released and the next request reads it
              return Uni.createFrom()
                  .completionStage(sender.get().toCompletionStage())
                  .invoke(response -> recordResponse(url, response));
            }
        )
    ).subscribe().with(promise::complete, promise::fail);
    return promise.future();
  }

  /**
   * The failure for a request whose budget ran out before it could be sent, logged at ERROR.
   */
  private static TimeoutException notSent(String url, Duration budget, Throwable lastFailure) {
    var message = "Didn't send %s: its %s retry budget ran out before it could be sent%s".formatted(
        UriUtil.withoutQuery(url),
        TimeUtil.humanReadableDuration(budget),
        lastFailure == null ? "" : "; last failure: " + UriUtil.redactUrls(lastFailure.getMessage())
    );
    Log.error(message);
    return new TimeoutException(message);
  }

  /**
   * Feed the response to the rate limiter, and throw {@link TooManyRequestsException} on a 429 so
   * the retry policy can wait out {@code Retry-After}.
   */
  private void recordResponse(String url, HttpResponse<Buffer> response) {
    if (response.statusCode() == 429) {
      rateLimiter.recordRateLimitedResponse(url, response);
      int retryAfter = RateLimitState.parseRetryAfterHeader(response);
      Log.warnf(
          "Rate limited by %s (retry-after: %ds, X-RateLimit-Limit=%s, Remaining=%s, Reset=%s)",
          UriUtil.withoutQuery(url), retryAfter,
          response.getHeader(RateLimitState.HEADER_LIMIT),
          response.getHeader(RateLimitState.HEADER_REMAINING),
          response.getHeader(RateLimitState.HEADER_RESET));
      throw new TooManyRequestsException(url, retryAfter);
    }
    rateLimiter.recordResponse(url, response);
  }
}
