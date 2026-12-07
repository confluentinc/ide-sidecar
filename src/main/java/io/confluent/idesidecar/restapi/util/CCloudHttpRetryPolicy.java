package io.confluent.idesidecar.restapi.util;

import io.confluent.idesidecar.restapi.exceptions.TooManyRequestsException;
import io.quarkus.logging.Log;
import io.quarkus.runtime.Startup;
import io.quarkus.runtime.annotations.RegisterForReflection;
import io.smallrye.mutiny.Uni;
import jakarta.annotation.PostConstruct;
import jakarta.enterprise.context.ApplicationScoped;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.DoubleSupplier;
import java.util.function.Function;
import org.eclipse.microprofile.config.inject.ConfigProperty;

/**
 * Retries outbound CCloud calls that fail with {@link TooManyRequestsException} (HTTP 429). Each
 * wait is the longer of the server's {@code Retry-After} and an exponential backoff (doubling
 * from {@code initial-backoff-ms} up to {@code max-backoff-ms}), plus up to
 * {@code jitter-factor} more on top. A request stops retrying after {@code max-retries}, or as
 * soon as the next wait would end more than {@code max-total-ms} after the operation started, and
 * then fails with the last 429, {@code Retry-After} included. The operation as a whole, including
 * rate-limiter waits and the attempt in flight, also fails with a {@link TimeoutException} once
 * {@code max-total-ms} has passed, except through {@link #applyRetryWithoutCutoff}. Used by both
 * the GraphQL fetcher path ({@code ConfluentCloudRestClient.wrapRequest}) and the auth path
 * ({@code CCloudHttpSender.send}).
 *
 * <p>Rate-limiter permits are taken per attempt by
 * {@link CCloudApiRateLimiter#withPermit}, which callers wrap around each attempt.
 */
@ApplicationScoped
@Startup
@RegisterForReflection
public class CCloudHttpRetryPolicy {

  @ConfigProperty(
      name = "ide-sidecar.connections.ccloud.rate-limit.retry.initial-backoff-ms",
      defaultValue = "1000"
  )
  long initialBackoffMs;

  @ConfigProperty(
      name = "ide-sidecar.connections.ccloud.rate-limit.retry.max-backoff-ms",
      defaultValue = "10000"
  )
  long maxBackoffMs;

  @ConfigProperty(
      name = "ide-sidecar.connections.ccloud.rate-limit.retry.max-retries",
      defaultValue = "5"
  )
  int maxRetries;

  @ConfigProperty(
      name = "ide-sidecar.connections.ccloud.rate-limit.retry.jitter-factor",
      defaultValue = "0.2"
  )
  double jitterFactor;

  @ConfigProperty(
      name = "ide-sidecar.connections.ccloud.rate-limit.retry.max-total-ms",
      defaultValue = "40000"
  )
  long maxTotalMs;

  /**
   * Fail at startup on a budget that isn't positive, which would fail every CCloud call at once.
   */
  @PostConstruct
  void checkSettings() {
    if (maxTotalMs <= 0) {
      throw new IllegalStateException(
          "ide-sidecar.connections.ccloud.rate-limit.retry.max-total-ms must be positive, but is %d"
              .formatted(maxTotalMs)
      );
    }
  }

  /**
   * How long one call, with its retries, may take.
   */
  public Duration budget() {
    return Duration.ofMillis(maxTotalMs);
  }

  /**
   * Retry {@code source} on 429s, with the time budget starting when it's subscribed.
   */
  public <T> Uni<T> applyRetry(String url, Uni<T> source) {
    return applyRetry(url, null, source);
  }

  /**
   * Like {@link #applyRetry(String, Uni)}, for a request whose answer mustn't be dropped once it's
   * sent, such as a token exchange that rotates the refresh token. The budget only stops new
   * retries; an attempt in flight runs to its own request timeout.
   */
  public <T> Uni<T> applyRetryWithoutCutoff(String url, Uni<T> source) {
    // per subscription, so a resubscribed source starts over
    return Uni.createFrom().deferred(
        () -> retryWithin(url, Instant.now().plusMillis(maxTotalMs), source, new Attempts())
    );
  }

  /**
   * Retry {@code source} on 429s, with the time budget starting at {@code startedAt}, such as
   * when the first page of a paged fetch was requested. A null {@code startedAt} starts the
   * budget when {@code source} is subscribed. Fails with a {@link TimeoutException} once the
   * budget has passed. Logs at ERROR when it gives up.
   */
  public <T> Uni<T> applyRetry(String url, Instant startedAt, Uni<T> source) {
    return applyRetry(url, startedAt, deadline -> source);
  }

  /**
   * Like {@link #applyRetry(String, Instant, Uni)}, handing {@code attempts} the budget's deadline
   * so each attempt can end its request by then. Otherwise an attempt still in flight at the hard
   * stop would run on to its own timeout after its caller had been told it failed.
   */
  public <T> Uni<T> applyRetry(
      String url,
      Instant startedAt,
      Function<Instant, Uni<T>> attempts
  ) {
    // per subscription, so a resubscribed source starts over
    return Uni.createFrom().deferred(() -> {
      // one reading of the clock, so a budget that starts now is exactly maxTotalMs
      var now = Instant.now();
      var deadline = (startedAt != null ? startedAt : now).plusMillis(maxTotalMs);
      var left = Duration.between(now, deadline);
      var tried = new Attempts();
      if (!left.isPositive()) {
        return Uni.createFrom().failure(budgetSpent(url, tried));
      }
      return retryWithin(url, deadline, attempts.apply(deadline), tried)
          // an attempt cut off at the deadline is the budget running out, logged once
          .onFailure(e -> ExceptionUtil.isTimeout(e) && !Instant.now().isBefore(deadline))
          .transform(e -> budgetSpent(url, tried))
          // a hard stop, so nested fetches add up to a known worst case
          .ifNoItem().after(left).failWith(() -> budgetSpent(url, tried));
    });
  }

  private TimeoutException budgetSpent(String url, Attempts attempts) {
    var retries = attempts.retries.get();
    var lastFailure = attempts.lastFailure.get();
    var message = "Ran out of the %s retry budget for %s (%d %s%s)".formatted(
        TimeUtil.humanReadableDuration(Duration.ofMillis(maxTotalMs)),
        url,
        retries,
        retries == 1 ? "retry" : "retries",
        lastFailure == null ? "" : "; last failure: " + lastFailure.getMessage()
    );
    Log.error(message);
    return new TimeoutException(message);
  }

  /**
   * The retries one call has made so far, and the last failure it retried.
   */
  private record Attempts(AtomicInteger retries, AtomicReference<Throwable> lastFailure) {

    Attempts() {
      this(new AtomicInteger(), new AtomicReference<>());
    }
  }

  private <T> Uni<T> retryWithin(String url, Instant deadline, Uni<T> source, Attempts attempts) {
    return source
        .onFailure(TooManyRequestsException.class)
        .retry()
        .when(failures -> {
          var retries = attempts.retries;
          return failures.onItem().transformToUniAndConcatenate(failure -> {
            var tooManyRequests = (TooManyRequestsException) failure;
            attempts.lastFailure.set(failure);
            var retry = retries.getAndIncrement();
            var wait = nextDelay(
                retry,
                tooManyRequests.getRetryAfterSeconds(),
                Instant.now(),
                deadline,
                () -> ThreadLocalRandom.current().nextDouble()
            );
            if (wait.isEmpty()) {
              Log.errorf(
                  "Not retrying %s after %d retries (Retry-After: %ds): %s",
                  url,
                  retry,
                  tooManyRequests.getRetryAfterSeconds(),
                  retry >= maxRetries
                      ? "retries ran out"
                      : "the next wait would pass the %dms budget".formatted(maxTotalMs)
              );
              return Uni.createFrom().failure(failure);
            }
            Log.debugf("Retrying %s in %dms after a 429", url, wait.get().toMillis());
            return Uni.createFrom().item(retry).onItem().delayIt().by(wait.get());
          });
        });
  }

  /**
   * How long to wait before retry number {@code retries} (0-based), or empty when it shouldn't
   * happen. A negative {@code retryAfterSeconds} means the 429 had no usable {@code Retry-After}.
   */
  Optional<Duration> nextDelay(
      int retries,
      int retryAfterSeconds,
      Instant now,
      Instant deadline,
      DoubleSupplier random
  ) {
    if (retries >= maxRetries) {
      return Optional.empty();
    }
    var backoff = Duration.ofMillis(
        Math.min(maxBackoffMs, initialBackoffMs << Math.min(retries, 30))
    );
    var retryAfter = Duration.ofSeconds(Math.max(0, retryAfterSeconds));
    var base = retryAfter.compareTo(backoff) > 0 ? retryAfter : backoff;
    var wait = Duration.ofMillis(
        Math.round(base.toMillis() * (1 + jitterFactor * random.getAsDouble()))
    );
    return now.plus(wait).isAfter(deadline) ? Optional.empty() : Optional.of(wait);
  }
}
