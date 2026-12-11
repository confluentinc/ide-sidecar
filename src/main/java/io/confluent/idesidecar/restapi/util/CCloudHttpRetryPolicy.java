package io.confluent.idesidecar.restapi.util;

import io.confluent.idesidecar.restapi.exceptions.TooManyRequestsException;
import io.confluent.idesidecar.restapi.exceptions.TransientServerErrorException;
import io.quarkus.logging.Log;
import io.quarkus.runtime.Startup;
import io.quarkus.runtime.annotations.RegisterForReflection;
import io.smallrye.mutiny.Uni;
import jakarta.annotation.PostConstruct;
import jakarta.enterprise.context.ApplicationScoped;
import java.net.ConnectException;
import java.net.UnknownHostException;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.DoubleSupplier;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import javax.net.ssl.SSLException;
import org.eclipse.microprofile.config.inject.ConfigProperty;

/**
 * Retries outbound CCloud calls that fail with {@link TooManyRequestsException} (HTTP 429), and,
 * for requests that are safe to send twice, 502, 503 and 504 responses and connection failures
 * (see {@link #applyIdempotentRetry}). Each wait is the longer of the server's
 * {@code Retry-After} and an exponential backoff (doubling from {@code initial-backoff-ms} up to
 * {@code max-backoff-ms}), plus up to {@code jitter-factor} more on top. A request stops retrying
 * after {@code max-retries}, or as soon as the next wait would end more than {@code max-total-ms}
 * after the operation started, and then fails with the last error, {@code Retry-After} included.
 * The operation as a whole, including rate-limiter waits and the attempt in flight, also fails
 * with a {@link TimeoutException} once {@code max-total-ms} has passed, except through
 * {@link #applyRetryWithoutCutoff}.
 * Used by both the GraphQL fetcher path ({@code ConfluentCloudRestClient.wrapRequest}) and the
 * auth path ({@code CCloudHttpSender.send}, 429s only).
 *
 * <p>Rate-limiter permits are taken per attempt by
 * {@link CCloudApiRateLimiter#withPermit}, which callers wrap around each attempt.
 */
@ApplicationScoped
@Startup
@RegisterForReflection
public class CCloudHttpRetryPolicy {

  /**
   * How long past the deadline the hard stop waits. A request is cut off at the deadline itself,
   * so this only ends what's still waiting then, such as for a rate-limiter permit.
   */
  private static final Duration HARD_STOP_GRACE = Duration.ofMillis(250);

  /**
   * How early a timeout can fail and still count as the budget running out, since the request's
   * timer and this class's clock aren't the same clock.
   */
  private static final Duration DEADLINE_SLACK = Duration.ofMillis(50);

  /**
   * Most retries after a refused connection or failed DNS lookup. Those rarely clear within a
   * budget, so more retries would only delay the error.
   */
  static final int MAX_CONNECT_RETRIES = 2;

  /**
   * The rate limiter's pace before CCloud reports its own, which sets the least time a retry needs
   * before the deadline.
   */
  @ConfigProperty(
      name = "ide-sidecar.connections.ccloud.rate-limit.default-permits-per-second",
      defaultValue = "4"
  )
  int defaultPermitsPerSecond = 4;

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
   * Fail at startup on settings that would break every CCloud call or retry: a rate, budget or
   * first wait that isn't positive, a longest wait under the first, a negative retry count or
   * jitter, a budget no longer than one permit's time, or, when retries are on, one too short for
   * any retry.
   */
  @PostConstruct
  void checkSettings() {
    check(
        defaultPermitsPerSecond > 0,
        "default-permits-per-second must be positive, but is %d", defaultPermitsPerSecond
    );
    check(maxTotalMs > 0, "retry.max-total-ms must be positive, but is %d", maxTotalMs);
    check(
        initialBackoffMs > 0,
        "retry.initial-backoff-ms must be positive, but is %d", initialBackoffMs
    );
    check(
        maxBackoffMs >= initialBackoffMs,
        "retry.max-backoff-ms must be at least initial-backoff-ms (%d), but is %d",
        initialBackoffMs, maxBackoffMs
    );
    check(maxRetries >= 0, "retry.max-retries must not be negative, but is %d", maxRetries);
    check(jitterFactor >= 0, "retry.jitter-factor must not be negative, but is %s", jitterFactor);
    // a request can wait one permit's time behind another, and a retry first waits the first
    // backoff too; subtracting, since a huge backoff would overflow a sum
    var permitMs = (long) Math.ceil(1000.0 / defaultPermitsPerSecond);
    check(
        maxTotalMs > permitMs,
        "retry.max-total-ms must be more than one permit's time"
            + " (1000 / default-permits-per-second, %dms), but is %d",
        permitMs, maxTotalMs
    );
    check(
        maxRetries == 0 || maxTotalMs - permitMs > initialBackoffMs,
        "retry.max-total-ms must be more than initial-backoff-ms (%d) plus one permit's time"
            + " (%dms), but is %d; or set retry.max-retries to 0",
        initialBackoffMs, permitMs, maxTotalMs
    );
  }

  private static void check(boolean ok, String message, Object... args) {
    if (!ok) {
      throw new IllegalStateException(
          "ide-sidecar.connections.ccloud.rate-limit." + message.formatted(args)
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
   * retries; an attempt in flight runs to its own request timeout. {@code attempt} gets the
   * budget's deadline, by which it must have been sent, and the last failure retried, if any.
   */
  public <T> Uni<T> applyRetryWithoutCutoff(
      String url,
      BiFunction<Instant, Supplier<Throwable>, Uni<T>> attempt
  ) {
    // per subscription, so a resubscribed source starts over
    return Uni.createFrom().deferred(() -> {
      var deadline = Instant.now().plusMillis(maxTotalMs);
      var attempts = new Attempts();
      return retryWithin(
          url,
          deadline,
          Uni.createFrom().deferred(() -> attempt.apply(deadline, attempts.lastFailure::get)),
          TooManyRequestsException.class::isInstance,
          attempts
      );
    });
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
   * Like {@link #applyRetry(String, Instant, Uni)}, handing {@code attempt} the budget's deadline
   * so each request can end by then. Otherwise a request still in flight at the hard stop would
   * run on to its own timeout after its caller had been told it failed.
   */
  public <T> Uni<T> applyRetry(
      String url,
      Instant startedAt,
      Function<Instant, Uni<T>> attempt
  ) {
    return retry(url, startedAt, attempt, TooManyRequestsException.class::isInstance);
  }

  /**
   * Like {@link #applyRetry(String, Instant, Uni)}, for a request that's safe to send twice, such
   * as a GET: also retries 502, 503 and 504 responses ({@link TransientServerErrorException}),
   * refused connections, and failed DNS lookups.
   */
  public <T> Uni<T> applyIdempotentRetry(String url, Instant startedAt, Uni<T> source) {
    return applyIdempotentRetry(url, startedAt, deadline -> source);
  }

  /**
   * Like {@link #applyIdempotentRetry(String, Instant, Uni)}, handing {@code attempt} the
   * budget's deadline, as {@link #applyRetry(String, Instant, Function)} does.
   */
  public <T> Uni<T> applyIdempotentRetry(
      String url,
      Instant startedAt,
      Function<Instant, Uni<T>> attempt
  ) {
    return retry(
        url, startedAt, attempt, CCloudHttpRetryPolicy::isRetryableForIdempotentRequest
    );
  }

  /**
   * Whether a request that's safe to send twice should be retried after {@code failure}. Timeouts
   * aren't retried, so retries can't outlast the caller's own timeout, and TLS failures aren't
   * either, since a retry won't fix them.
   */
  static boolean isRetryableForIdempotentRequest(Throwable failure) {
    // only when thrown directly, as the Retry-After lookup and the caller's unwrap expect
    if (failure instanceof TooManyRequestsException
        || failure instanceof TransientServerErrorException) {
      return true;
    }
    var retryable = false;
    for (var cause = failure; cause != null; cause = cause.getCause()) {
      if (isTimeoutOrTlsFailure(cause)) {
        // even when wrapped in, or wrapping, a connect or DNS failure
        return false;
      }
      retryable |= cause instanceof ConnectException || cause instanceof UnknownHostException;
    }
    return retryable;
  }

  /**
   * A refused connection or failed DNS lookup, rather than a 429 or 5xx thrown directly.
   */
  private static boolean isConnectFailure(Throwable failure) {
    if (failure instanceof TooManyRequestsException
        || failure instanceof TransientServerErrorException) {
      return false;
    }
    for (var cause = failure; cause != null; cause = cause.getCause()) {
      if (cause instanceof ConnectException || cause instanceof UnknownHostException) {
        return true;
      }
    }
    return false;
  }

  /**
   * A timeout as {@link ExceptionUtil#isTimeoutType} defines it, or any TLS failure.
   */
  private static boolean isTimeoutOrTlsFailure(Throwable failure) {
    return ExceptionUtil.isTimeoutType(failure) || failure instanceof SSLException;
  }

  private <T> Uni<T> retry(
      String url,
      Instant startedAt,
      Function<Instant, Uni<T>> attempt,
      Predicate<Throwable> retryable
  ) {
    // per subscription, so a resubscribed source starts over
    return Uni.createFrom().deferred(() -> {
      // one reading of the clock, so a budget that starts now is exactly maxTotalMs
      var now = Instant.now();
      var deadline = (startedAt != null ? startedAt : now).plusMillis(maxTotalMs);
      var left = Duration.between(now, deadline);
      var attempts = new Attempts();
      if (!left.isPositive()) {
        return Uni.createFrom().failure(budgetSpent(url, attempts, null));
      }
      return retryWithin(url, deadline, attempt.apply(deadline), retryable, attempts)
          // a request cut off at the deadline is the budget running out
          .onFailure(e -> ExceptionUtil.isTimeout(e)
              && !Instant.now().isBefore(deadline.minus(DEADLINE_SLACK)))
          .transform(e -> budgetSpent(url, attempts, e))
          // a backstop, so nested fetches add up to a known worst case
          .ifNoItem().after(left.plus(HARD_STOP_GRACE))
          .failWith(() -> budgetSpent(url, attempts, null));
    });
  }

  /**
   * The failure for a call whose budget ran out, logged at ERROR once per call. {@code cutOff} is
   * the request the deadline ended, if any.
   */
  private TimeoutException budgetSpent(String url, Attempts attempts, Throwable cutOff) {
    var retries = attempts.retries.get();
    var lastFailure = cutOff != null ? cutOff : attempts.lastFailure.get();
    var message = "Ran out of the %s retry budget for %s (%d %s%s)".formatted(
        TimeUtil.humanReadableDuration(Duration.ofMillis(maxTotalMs)),
        UriUtil.withoutQuery(url),
        retries,
        retries == 1 ? "retry" : "retries",
        lastFailure == null ? "" : "; last failure: " + UriUtil.redactUrls(lastFailure.getMessage())
    );
    // the deadline's cut-off and the hard stop can both fire at about the same time
    if (attempts.reported.compareAndSet(false, true)) {
      Log.error(message);
    }
    var spent = new TimeoutException(message);
    if (cutOff != null) {
      spent.initCause(cutOff);
    }
    return spent;
  }

  /**
   * The retries one call has made so far, the last failure it retried, and whether it has
   * reported running out of budget.
   */
  private record Attempts(
      AtomicInteger retries,
      AtomicReference<Throwable> lastFailure,
      AtomicBoolean reported
  ) {

    Attempts() {
      this(new AtomicInteger(), new AtomicReference<>(), new AtomicBoolean());
    }
  }

  private <T> Uni<T> retryWithin(
      String url,
      Instant deadline,
      Uni<T> source,
      Predicate<Throwable> retryable,
      Attempts attempts
  ) {
    return source
        .onFailure(retryable)
        .retry()
        .when(failures -> {
          var retries = attempts.retries;
          return failures.onItem().transformToUniAndConcatenate(failure -> {
            attempts.lastFailure.set(failure);
            var retry = retries.getAndIncrement();
            var retryAfterSeconds = retryAfterSeconds(failure);
            var connectRetriesSpent =
                retry >= MAX_CONNECT_RETRIES && isConnectFailure(failure);
            var wait = connectRetriesSpent ? Optional.<Duration>empty() : nextDelay(
                retry,
                retryAfterSeconds,
                Instant.now(),
                deadline,
                () -> ThreadLocalRandom.current().nextDouble()
            );
            if (wait.isEmpty()) {
              Log.errorf(
                  "Not retrying %s after %d retries%s, because %s: %s",
                  UriUtil.withoutQuery(url),
                  retry,
                  retryAfterSeconds >= 0
                      ? " (Retry-After: %ds)".formatted(retryAfterSeconds)
                      : "",
                  retry >= maxRetries || connectRetriesSpent
                      ? "retries ran out"
                      : "the next wait would pass the %dms budget".formatted(maxTotalMs),
                  failure.getMessage()
              );
              return Uni.createFrom().failure(failure);
            }
            Log.debugf(
                "Retrying %s in %dms after: %s",
                UriUtil.withoutQuery(url),
                wait.get().toMillis(),
                failure.getMessage()
            );
            return Uni.createFrom().item(retry).onItem().delayIt().by(wait.get());
          });
        });
  }

  private static int retryAfterSeconds(Throwable failure) {
    if (failure instanceof TooManyRequestsException tooManyRequests) {
      return tooManyRequests.getRetryAfterSeconds();
    }
    if (failure instanceof TransientServerErrorException unavailable) {
      return unavailable.getRetryAfterSeconds();
    }
    return -1;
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
    // a retry that starts with less than one permit's time left can't be sent in time anyway
    var lastStart = deadline.minusNanos(1_000_000_000L / defaultPermitsPerSecond);
    if (!now.plus(wait).isAfter(lastStart)) {
      return Optional.of(wait);
    }
    // jitter only spreads retries out, so drop it rather than give up on a wait that fits
    return now.plus(base).isAfter(lastStart) ? Optional.empty() : Optional.of(base);
  }
}
