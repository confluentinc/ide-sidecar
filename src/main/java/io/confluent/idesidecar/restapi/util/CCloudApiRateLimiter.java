package io.confluent.idesidecar.restapi.util;

import io.quarkus.logging.Log;
import io.quarkus.runtime.annotations.RegisterForReflection;
import io.smallrye.mutiny.Uni;
import io.vertx.ext.web.client.HttpResponse;
import jakarta.enterprise.context.ApplicationScoped;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.eclipse.microprofile.config.inject.ConfigProperty;

/**
 * Adaptive, non-blocking rate limiter for outbound CCloud API requests, keyed per endpoint.
 *
 * <p>CCloud enforces rate limits per endpoint, not as one shared budget; observed
 * {@code X-RateLimit-Limit} values vary (5, 20, 40, 300) across endpoints in the same session.
 * This class therefore holds a {@link Bucket} per endpoint key (URL path), and each bucket
 * independently observes its own {@code X-RateLimit-*} headers.
 *
 * <p>Before a bucket's first server response, it falls back to a configurable default rate.
 * Once headers are observed, the bucket paces requests proportionally across the remaining
 * window.
 *
 * <p>Thread safety: the bucket registry is a {@link ConcurrentHashMap}; each bucket uses atomic
 * state with CAS loops; returned {@link Uni}s use non-blocking delays so the Vert.x event loop
 * stays free.
 */
@ApplicationScoped
@RegisterForReflection
public class CCloudApiRateLimiter {

  /**
   * The longest a 429 pauses its endpoint for: the retry budget, since every request gives up
   * once that has passed. The pause applies to every later request to that endpoint, so an
   * hours-long {@code Retry-After} shouldn't stall them all.
   */
  @ConfigProperty(
      name = "ide-sidecar.connections.ccloud.rate-limit.retry.max-total-ms",
      defaultValue = "40000"
  )
  long maxRateLimitedPauseMs = 40_000;

  private final boolean enabled;
  private final int defaultPermitsPerSecond;
  private final ConcurrentHashMap<String, Bucket> buckets = new ConcurrentHashMap<>();

  /**
   * @param enabled when false, all public methods short-circuit so no proactive pacing happens
   *     (useful for A/B comparison against the unthrottled baseline). The 429 retry chain in
   *     {@code ConfluentRestClient} is independent and still fires; set
   *     {@code rate-limit.retry.max-retries: 0} to also disable retry.
   * @param defaultPermitsPerSecond fallback rate (req/sec) before the first server response with
   *     {@code X-RateLimit-*} headers arrives for a given bucket; must be positive. After the
   *     first response lands, the server-reported integer {@code X-RateLimit-Limit} takes over.
   */
  public CCloudApiRateLimiter(
      @ConfigProperty(
          name = "ide-sidecar.connections.ccloud.rate-limit.enabled",
          defaultValue = "true"
      )
      boolean enabled,
      @ConfigProperty(
          name = "ide-sidecar.connections.ccloud.rate-limit.default-permits-per-second",
          defaultValue = "4"
      )
      int defaultPermitsPerSecond
  ) {
    if (defaultPermitsPerSecond <= 0) {
      throw new IllegalArgumentException(
          "default-permits-per-second must be positive, got: " + defaultPermitsPerSecond
      );
    }
    this.enabled = enabled;
    this.defaultPermitsPerSecond = defaultPermitsPerSecond;
    if (!enabled) {
      Log.info("CCloud API rate limiting is disabled via "
          + "ide-sidecar.connections.ccloud.rate-limit.enabled=false");
    }
  }

  /**
   * Run {@code attempt} under a permit from {@code url}'s bucket. The permit is taken when the
   * returned {@link Uni} is subscribed, so each retry takes its own and re-reads the bucket, and
   * it's released exactly once when the attempt ends: with an item, a failure, or a cancellation.
   * Feed responses to {@link #recordResponse} or {@link #recordRateLimitedResponse}, which update
   * the bucket's pacing but don't release the permit.
   */
  public <T> Uni<T> withPermit(String url, Supplier<Uni<T>> attempt) {
    return withPermit(url, null, null, attempt);
  }

  /**
   * Like {@link #withPermit(String, Supplier)}, but fails with {@code tooLate} instead of waiting
   * for a permit past {@code acquireBy}. A waiter that gives up hands back its slot, and
   * {@code attempt} doesn't run.
   */
  public <T> Uni<T> withPermit(
      String url,
      Instant acquireBy,
      Supplier<Throwable> tooLate,
      Supplier<Uni<T>> attempt
  ) {
    return Uni.createFrom().deferred(() -> {
      // one read of the clock: a wait that's positive when checked stays positive when used
      var left = acquireBy == null ? null : Duration.between(Instant.now(), acquireBy);
      if (left != null && !left.isPositive()) {
        return Uni.createFrom().failure(tooLate);
      }
      if (!enabled) {
        return attempt.get();
      }
      var bucket = bucketFor(url);
      var released = new AtomicBoolean();
      var permit = left == null
          ? bucket.acquire()
          : bucket.acquire().ifNoItem().after(left).failWith(tooLate);
      return permit
          // the permit can still win against the timeout after the deadline, when both are late
          .chain(() -> acquireBy != null && !Instant.now().isBefore(acquireBy)
              ? Uni.createFrom().<T>failure(tooLate)
              : attempt.get())
          .onTermination().invoke(() -> {
            if (released.compareAndSet(false, true)) {
              bucket.notifyRequestCompleted();
            }
          });
    });
  }

  /**
   * Acquire a single rate-limit permit from the bucket for {@code url}, right away rather than on
   * subscription. Each call must be followed by exactly one {@link #notifyRequestCompleted};
   * request code uses {@link #withPermit}, which does both.
   */
  Uni<Void> acquire(String url) {
    if (!enabled) {
      return Uni.createFrom().voidItem();
    }
    return bucketFor(url).acquire();
  }

  /**
   * Record a successful HTTP response: parse {@code X-RateLimit-*} headers if present and feed
   * them to the matching bucket.
   */
  public void recordResponse(String url, HttpResponse<?> response) {
    if (!enabled) {
      return;
    }
    bucketFor(url).recordResponse(response, maxRateLimitedPauseMs / 1000.0);
  }

  /**
   * Record a 429 response: parse {@code Retry-After} (falling back to a 1-second pause if absent
   * or unparseable) and feed an exhaustion state to the matching bucket.
   */
  public void recordRateLimitedResponse(String url, HttpResponse<?> response) {
    if (!enabled) {
      return;
    }
    bucketFor(url).recordRateLimitedResponse(response, maxRateLimitedPauseMs / 1000.0);
  }

  /**
   * Release a permit taken with {@link #acquire}.
   */
  void notifyRequestCompleted(String url) {
    if (!enabled) {
      return;
    }
    bucketFor(url).notifyRequestCompleted();
  }

  /**
   * The number of permits currently taken from {@code url}'s bucket.
   */
  int inflight(String url) {
    var bucket = buckets.get(bucketKey(url));
    return bucket == null ? 0 : bucket.inflight.get();
  }

  /** Returns the latest observed state for {@code url}'s bucket, or null if none yet. */
  public RateLimitState getLatestState(String url) {
    var bucket = buckets.get(bucketKey(url));
    return bucket == null ? null : bucket.latestState.get();
  }

  /** Number of distinct endpoint buckets observed; useful for diagnostics and tests. */
  public int bucketCount() {
    return buckets.size();
  }

  /**
   * Clear all buckets. Intended for tests that share the {@code @ApplicationScoped} singleton
   * across methods, where leftover state would pollute later assertions.
   */
  public void reset() {
    buckets.clear();
  }

  /**
   * Derive a bucket key from a request URL. We use the URL path (no host, no query string),
   * since CCloud's budgets are per-API not per-resource (e.g., {@code /api/cmk/v2/clusters} is
   * one bucket regardless of {@code environment=}).
   *
   * <p>A leading {@code /api/} prefix is stripped so first-page calls (which include the prefix)
   * and pagination next-page calls (whose {@code metadata.next} URL drops it) share one bucket.
   */
  static String bucketKey(String url) {
    if (url == null || url.isEmpty()) {
      return "";
    }
    try {
      var path = URI.create(url).getPath();
      if (path == null || path.isEmpty()) {
        return url;
      }
      return path.startsWith("/api/") ? path.substring("/api".length()) : path;
    } catch (IllegalArgumentException e) {
      Log.warnf(
          "Could not parse URL for rate-limit bucket key, using raw URL: %s (%s)",
          url, e.getMessage()
      );
      return url;
    }
  }

  private Bucket bucketFor(String url) {
    return buckets.computeIfAbsent(
        bucketKey(url),
        k -> new Bucket(k, defaultPermitsPerSecond)
    );
  }

  /**
   * Per-endpoint state and pacing logic. One instance per bucket key; the outer limiter is a
   * registry/dispatcher over these.
   */
  private static final class Bucket {

    private static final double NANOS_PER_SECOND = 1_000_000_000.0;

    // Heuristic for distinguishing relative-seconds vs absolute-epoch-seconds Reset values.
    // CCloud's GraphQL endpoints emit small relative values (<= 60s typically); auth's
    // /oauth/token has been observed emitting absolute Unix epoch timestamps (~1.78 billion).
    // Anything larger than a year of seconds is almost certainly an epoch.
    private static final double EPOCH_RESET_THRESHOLD_SECONDS = 31_536_000.0;

    private final String key;
    private final int defaultPermitsPerSecond;
    private final AtomicReference<RateLimitState> latestState = new AtomicReference<>(null);
    private final AtomicInteger inflight = new AtomicInteger(0);
    private final AtomicLong lastAdmitNanos = new AtomicLong(0);
    // reservations whose waiters gave up, each mapped to the slot before it
    private final Map<Long, Long> cancelled = new ConcurrentHashMap<>();
    private final AtomicBoolean wasExhausted = new AtomicBoolean(false);

    Bucket(String key, int defaultPermitsPerSecond) {
      this.key = key;
      this.defaultPermitsPerSecond = defaultPermitsPerSecond;
    }

    Uni<Void> acquire() {
      long now = System.nanoTime();
      long minIntervalNanos = computeMinIntervalNanos(now);
      var pauseEnd = pauseEndNanos();

      while (true) {
        long lastAdmit = lastAdmitNanos.get();
        // behind a 429, everyone waits for the pause to end and then goes at the default rate,
        // instead of each waiting a whole pause after the one before
        long target = pauseEnd.isPresent()
            ? Math.max(now, Math.max(pauseEnd.getAsLong(), lastAdmit + defaultIntervalNanos()))
            : Math.max(now, lastAdmit + minIntervalNanos);
        if (lastAdmitNanos.compareAndSet(lastAdmit, target)) {
          inflight.incrementAndGet();
          long waitNanos = target - now;
          if (waitNanos <= 0) {
            return Uni.createFrom().voidItem();
          }
          long waitMs = Math.max(1, waitNanos / 1_000_000);
          Log.debugf(
              "Rate limiter %s: waiting %dms for permit (inflight=%d)",
              key, (Object) waitMs, (Object) inflight.get()
          );
          var reserved = target;
          return Uni.createFrom().voidItem()
              .onItem().delayIt().by(Duration.ofMillis(waitMs))
              .onCancellation().invoke(() -> release(reserved, lastAdmit));
        }
      }
    }

    /**
     * Hand back the slot reserved at {@code reserved} by a waiter that gave up. Slots at the end
     * of the line go back whatever order their waiters gave up in; a slot with a live waiter
     * behind it stays taken until that waiter gives up too. Synchronized so two releasers can't
     * both unwind through one cancelled slot: one that a new waiter has since reserved again
     * would be handed out twice.
     */
    private synchronized void release(long reserved, long before) {
      cancelled.put(reserved, before);
      while (true) {
        long last = lastAdmitNanos.get();
        var previous = cancelled.get(last);
        if (previous == null) {
          break;
        }
        if (lastAdmitNanos.compareAndSet(last, previous)) {
          cancelled.remove(last);
        }
      }
      // a slot already past can't hold anyone up
      long now = System.nanoTime();
      cancelled.keySet().removeIf(slot -> slot - now < 0);
    }

    void recordResponse(HttpResponse<?> response, double maxPauseSeconds) {
      var state = RateLimitState.fromHeaders(response);
      if (state == null) {
        return;
      }
      state = normalizeReset(state);
      // an exhausted budget pauses the endpoint until Reset, capped as a 429's Retry-After is
      if (state.remaining() <= 0 && state.resetSeconds() > maxPauseSeconds) {
        state = new RateLimitState(
            state.limit(), state.remaining(), maxPauseSeconds, state.receivedAtNanos()
        );
      }
      update(state);
    }

    void recordRateLimitedResponse(HttpResponse<?> response, double maxPauseSeconds) {
      int retryAfter = RateLimitState.parseRetryAfterHeader(response);
      update(new RateLimitState(
          -1, 0,
          Math.min(retryAfter >= 0 ? retryAfter : 1.0, maxPauseSeconds),
          System.nanoTime()
      ));
    }

    void notifyRequestCompleted() {
      inflight.decrementAndGet();
    }

    private void update(RateLimitState state) {
      latestState.getAndUpdate(current ->
          current == null || state.receivedAtNanos() >= current.receivedAtNanos()
              ? state
              : current
      );
      if (state.remaining() > 0 && wasExhausted.compareAndSet(true, false)) {
        Log.infof(
            "Bucket %s: rate-limit budget recovered: remaining=%d, reset=%.1fs",
            key, (Object) state.remaining(), state.resetSeconds()
        );
      }
      Log.debugf(
          "Bucket %s: updated remaining=%d, reset=%.1fs, limit=%d",
          key, (Object) state.remaining(), state.resetSeconds(), (Object) state.limit()
      );
    }

    /**
     * Convert an absolute Unix-epoch Reset value into a relative seconds-until-reset; pass
     * relative values through unchanged. Defends against {@code /oauth/token}'s epoch semantics
     * (every other observed endpoint uses relative seconds).
     */
    private RateLimitState normalizeReset(RateLimitState raw) {
      if (raw.resetSeconds() <= EPOCH_RESET_THRESHOLD_SECONDS) {
        return raw;
      }
      double nowEpoch = System.currentTimeMillis() / 1000.0;
      double relative = Math.max(0.0, raw.resetSeconds() - nowEpoch);
      Log.warnf(
          "Bucket %s: X-RateLimit-Reset=%.0f looks like an absolute epoch timestamp;"
              + " interpreting as %.1fs from now",
          key, raw.resetSeconds(), relative
      );
      return new RateLimitState(raw.limit(), raw.remaining(), relative, raw.receivedAtNanos());
    }

    /**
     * When the pause after a 429 or an exhausted budget ends, if the bucket is exhausted. Not a
     * sentinel, since {@link System#nanoTime} can be negative.
     */
    private OptionalLong pauseEndNanos() {
      var state = latestState.get();
      if (state == null || state.remaining() > 0) {
        return OptionalLong.empty();
      }
      return OptionalLong.of(
          state.receivedAtNanos() + (long) (state.resetSeconds() * NANOS_PER_SECOND)
      );
    }

    private long defaultIntervalNanos() {
      return (long) (NANOS_PER_SECOND / defaultPermitsPerSecond);
    }

    private long computeMinIntervalNanos(long now) {
      var state = latestState.get();
      if (state == null) {
        return (long) (NANOS_PER_SECOND / defaultPermitsPerSecond);
      }

      double elapsedSinceState = (now - state.receivedAtNanos()) / NANOS_PER_SECOND;
      double remainingWindow = Math.max(0.1, state.resetSeconds() - elapsedSinceState);

      // Only the server's reported budget can declare actual exhaustion. A 429 is the explicit
      // signal: recordRateLimitedResponse stores remaining=0, which lands us here. The local
      // inflight counter must NOT trigger a full-window pause - during the initial fan-out,
      // inflight briefly exceeds remaining (we admit several requests before any response feeds
      // updated state back), and treating that as exhaustion produces spurious 1-second pauses.
      if (state.remaining() <= 0) {
        if (wasExhausted.compareAndSet(false, true)) {
          Log.infof(
              "Bucket %s: rate-limit budget exhausted, pausing %.1fs until window resets",
              key, remainingWindow
          );
        }
        return (long) (remainingWindow * NANOS_PER_SECOND);
      }

      // Pace remaining requests evenly across the window, subtracting inflight so concurrent
      // in-flight calls tighten the spacing but never force a full pause. Clamp to >=1 so a
      // momentary inflight overshoot still produces a sensible interval (window/2 worst case).
      int effectiveRemaining = Math.max(1, state.remaining() - inflight.get());
      return (long) ((remainingWindow / (effectiveRemaining + 1)) * NANOS_PER_SECOND);
    }
  }
}
