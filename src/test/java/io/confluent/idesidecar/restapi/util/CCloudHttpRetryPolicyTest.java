package io.confluent.idesidecar.restapi.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.confluent.idesidecar.restapi.exceptions.TooManyRequestsException;
import io.confluent.idesidecar.restapi.exceptions.TransientServerErrorException;
import io.netty.channel.ConnectTimeoutException;
import io.smallrye.mutiny.Uni;
import java.net.ConnectException;
import java.net.UnknownHostException;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.SSLHandshakeException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class CCloudHttpRetryPolicyTest {

  private static final String URL = "https://api.confluent.cloud/org/v2/environments";
  private static final Instant NOW = Instant.parse("2026-11-06T12:00:00Z");
  private static final Instant FAR_DEADLINE = NOW.plusSeconds(600);

  private final CCloudHttpRetryPolicy policy = new CCloudHttpRetryPolicy();

  @BeforeEach
  void configure() {
    policy.initialBackoffMs = 1_000;
    policy.maxBackoffMs = 10_000;
    policy.maxRetries = 5;
    policy.jitterFactor = 0.2;
    policy.maxTotalMs = 40_000;
    policy.defaultPermitsPerSecond = 4;
  }

  @Test
  void theSettingsShouldPassWhenTheyAreUsable() {
    policy.checkSettings();
  }

  @Test
  void theBudgetMustBePositive() {
    // a 0 would fail every CCloud call at once
    policy.maxTotalMs = 0;

    var thrown = assertThrows(IllegalStateException.class, policy::checkSettings);

    assertEquals(
        "ide-sidecar.connections.ccloud.rate-limit.retry.max-total-ms must be positive, but is 0",
        thrown.getMessage()
    );
  }

  @Test
  void theDefaultRateMustBePositive() {
    // a 0 would only fail on the first CCloud call
    policy.defaultPermitsPerSecond = 0;

    var thrown = assertThrows(IllegalStateException.class, policy::checkSettings);

    assertEquals(
        "ide-sidecar.connections.ccloud.rate-limit.default-permits-per-second must be positive,"
            + " but is 0",
        thrown.getMessage()
    );
  }

  @Test
  void theBudgetMustOutlastOnePermitAndTheFirstBackoff() {
    // a retry waits at least the 1s backoff and needs a 250ms permit before the deadline
    policy.maxTotalMs = 1_000;

    var thrown = assertThrows(IllegalStateException.class, policy::checkSettings);

    assertEquals(
        "ide-sidecar.connections.ccloud.rate-limit.retry.max-total-ms must be more than"
            + " initial-backoff-ms (1000) plus one permit's time (250ms), but is 1000;"
            + " or set retry.max-retries to 0",
        thrown.getMessage()
    );
  }

  @Test
  void theBudgetNeedNotOutlastABackoffWhenRetriesAreOff() {
    policy.maxRetries = 0;
    policy.maxTotalMs = 300;

    policy.checkSettings();
  }

  @Test
  void theBudgetMustOutlastOnePermitEvenWhenRetriesAreOff() {
    // a request can wait one permit's time behind another
    policy.maxRetries = 0;
    policy.maxTotalMs = 200;

    var thrown = assertThrows(IllegalStateException.class, policy::checkSettings);

    assertEquals(
        "ide-sidecar.connections.ccloud.rate-limit.retry.max-total-ms must be more than one"
            + " permit's time (1000 / default-permits-per-second, 250ms), but is 200",
        thrown.getMessage()
    );
  }

  @Test
  void aHugeBackoffShouldNotOverflowTheBudgetCheck() {
    policy.initialBackoffMs = Long.MAX_VALUE;
    policy.maxBackoffMs = Long.MAX_VALUE;

    assertThrows(IllegalStateException.class, policy::checkSettings);
  }

  @Test
  void aBackoffThatIsntPositiveShouldBeNamedBeforeTheBudget() {
    policy.initialBackoffMs = 0;
    policy.maxTotalMs = 200;

    var thrown = assertThrows(IllegalStateException.class, policy::checkSettings);

    assertTrue(thrown.getMessage().contains("initial-backoff-ms must be positive"));
  }

  @Test
  void theInitialBackoffMustBePositive() {
    // a 0 wait fails every retry without Retry-After, since a delay must be positive
    policy.initialBackoffMs = 0;

    var thrown = assertThrows(IllegalStateException.class, policy::checkSettings);

    assertTrue(thrown.getMessage().contains("initial-backoff-ms must be positive"));
  }

  @Test
  void theMaxBackoffMustNotBeUnderTheInitialBackoff() {
    policy.maxBackoffMs = policy.initialBackoffMs - 1;

    var thrown = assertThrows(IllegalStateException.class, policy::checkSettings);

    assertTrue(thrown.getMessage().contains("max-backoff-ms must be at least"));
  }

  @Test
  void theRetriesAndJitterMustNotBeNegative() {
    policy.maxRetries = -1;
    assertThrows(IllegalStateException.class, policy::checkSettings);

    policy.maxRetries = 5;
    policy.jitterFactor = -0.1;
    assertThrows(IllegalStateException.class, policy::checkSettings);
  }

  @Test
  void applyRetryShouldReportAnAttemptCutOffAtTheDeadlineAsTheSpentBudget() {
    policy.maxTotalMs = 200;
    var cutOff = new TimeoutException("localhost didn't respond within 0.2s");

    var thrown = assertThrows(
        CompletionException.class,
        () -> policy
            .applyRetry(URL, null, deadline -> Uni.createFrom().item(0)
                // fails just after the deadline, as a request capped at it does
                .onItem().delayIt().by(Duration.between(Instant.now(), deadline).plusMillis(5))
                .onItem().failWith(() -> cutOff))
            .await().atMost(Duration.ofSeconds(5))
    );

    var spent = assertInstanceOf(TimeoutException.class, thrown.getCause());
    assertTrue(spent.getMessage().startsWith("Ran out of the "), spent.getMessage());
    assertTrue(
        spent.getMessage().endsWith("(0 retries; last failure: " + cutOff.getMessage() + ")"),
        spent.getMessage()
    );
    assertEquals(cutOff, spent.getCause());
  }

  @Test
  void theSpentBudgetShouldNotQuoteTheLastFailuresQueryString() {
    policy.maxTotalMs = 200;
    var cutOff = new TimeoutException(
        "GET " + URL + "?page_token=secret didn't respond within 0.2s"
    );

    var thrown = assertThrows(
        CompletionException.class,
        () -> policy
            .applyRetry(URL, null, deadline -> Uni.createFrom().item(0)
                .onItem().delayIt().by(Duration.between(Instant.now(), deadline).plusMillis(5))
                .onItem().failWith(() -> cutOff))
            .await().atMost(Duration.ofSeconds(5))
    );

    var spent = thrown.getCause().getMessage();
    assertFalse(spent.contains("secret"), spent);
    assertTrue(spent.contains("last failure: GET " + URL + "?<redacted> didn't respond"), spent);
  }

  @Test
  void shouldWaitAtLeastRetryAfter() {
    var wait = policy.nextDelay(0, 30, NOW, FAR_DEADLINE, () -> 0.0);

    assertEquals(Duration.ofSeconds(30), wait.orElseThrow());
  }

  @Test
  void shouldAddJitterOnTopOfRetryAfter() {
    var wait = policy.nextDelay(0, 30, NOW, FAR_DEADLINE, () -> 1.0);

    // 30s plus the full 20% jitter
    assertEquals(Duration.ofSeconds(36), wait.orElseThrow());
  }

  @Test
  void shouldUseBackoffWhenRetryAfterIsZero() {
    var wait = policy.nextDelay(0, 0, NOW, FAR_DEADLINE, () -> 0.0);

    // no Retry-After to wait out, so the 1s initial backoff
    assertEquals(Duration.ofSeconds(1), wait.orElseThrow());
  }

  @Test
  void shouldDoubleTheBackoffUpToTheMax() {
    // 1s doubled per retry; retry 4 would be 16s, so it's capped at the 10s max
    assertEquals(Duration.ofSeconds(2), backoffWithoutRetryAfter(1));
    assertEquals(Duration.ofSeconds(8), backoffWithoutRetryAfter(3));
    assertEquals(Duration.ofSeconds(10), backoffWithoutRetryAfter(4));
  }

  @Test
  void shouldNotRetryWhenRetryAfterWouldPassTheDeadline() {
    var wait = policy.nextDelay(0, 30, NOW, NOW.plusSeconds(10), () -> 0.0);

    assertTrue(wait.isEmpty());
  }

  @Test
  void shouldWaitOutARetryAfterThatFitsEvenWhenItsJitterWouldNot() {
    // 35s plus up to 20% jitter can pass a deadline 39s away, though 35s alone fits
    var wait = policy.nextDelay(0, 35, NOW, NOW.plusSeconds(39), () -> 0.9);

    assertEquals(Optional.of(Duration.ofSeconds(35)), wait);
  }

  @Test
  void shouldNotRetryWhenTheRetryWouldLeaveNoTimeToSendIt() {
    // the wait fits, but the retry would start 100ms before the deadline, under one 250ms permit
    var wait = policy.nextDelay(0, 30, NOW, NOW.plusMillis(30_100), () -> 0.0);

    assertTrue(wait.isEmpty(), wait.toString());
  }

  @Test
  void shouldNotRetryAfterTheLastAttempt() {
    // retry index 5 would be a sixth retry, one past max-retries
    var wait = policy.nextDelay(5, 1, NOW, FAR_DEADLINE, () -> 0.0);

    assertTrue(wait.isEmpty());
  }

  @Test
  void applyRetryShouldPropagateTheLast429WhenRetriesRunOut() {
    shortenWaits();
    var attempts = new AtomicInteger();
    var source = Uni.createFrom().<String>deferred(() -> Uni.createFrom().failure(
        new TooManyRequestsException(URL, attempts.incrementAndGet())
    ));

    var thrown = assertThrows(
        TooManyRequestsException.class,
        () -> policy.applyRetry(URL, source).await().atMost(Duration.ofSeconds(5))
    );

    // 1 try and 2 retries, and the failure is the last 429, Retry-After included
    assertEquals(3, attempts.get());
    assertEquals(3, thrown.getRetryAfterSeconds());
  }

  @Test
  void applyRetryShouldLeaveTheQueryStringOutOfTheSpentBudget() {
    shortenWaits();
    var startedLongAgo = Instant.now().minusMillis(policy.maxTotalMs);

    var thrown = assertThrows(
        CompletionException.class,
        () -> policy
            .applyRetry(URL + "?page_token=abc", startedLongAgo, Uni.createFrom().item("unused"))
            .await().atMost(Duration.ofSeconds(5))
    );

    assertEquals(
        "Ran out of the 5s retry budget for " + URL + " (0 retries)", thrown.getCause().getMessage()
    );
  }

  @Test
  void applyRetryShouldStopWhenTheOperationsBudgetIsSpent() {
    shortenWaits();
    var attempts = new AtomicInteger();
    var source = Uni.createFrom().<String>deferred(() -> {
      attempts.incrementAndGet();
      return Uni.createFrom().failure(new TooManyRequestsException(URL, 0));
    });
    var startedLongAgo = Instant.now().minusMillis(policy.maxTotalMs);

    var thrown = assertThrows(
        CompletionException.class,
        () -> policy.applyRetry(URL, startedLongAgo, source).await().atMost(Duration.ofSeconds(5))
    );

    assertInstanceOf(TimeoutException.class, thrown.getCause());
    // 5s is the budget shortenWaits sets
    assertEquals(
        "Ran out of the 5s retry budget for " + URL + " (0 retries)", thrown.getCause().getMessage()
    );
    assertEquals(0, attempts.get());
  }

  @Test
  void applyRetryShouldGiveUpOnARequestThatOutlastsTheBudget() {
    policy.maxTotalMs = 200;
    var started = System.nanoTime();

    var thrown = assertThrows(
        CompletionException.class,
        () -> policy.applyRetry(URL, Uni.createFrom().nothing())
            .await().atMost(Duration.ofSeconds(5))
    );

    var elapsed = Duration.ofNanos(System.nanoTime() - started);
    assertInstanceOf(TimeoutException.class, thrown.getCause());
    assertTrue(elapsed.toMillis() >= 200, "gave up before the budget: " + elapsed);
    // 10x the budget, as slack for a slow machine
    assertTrue(elapsed.toMillis() < 2_000, "took " + elapsed);
  }

  @Test
  void applyRetryShouldNotRetryOtherFailures() {
    shortenWaits();
    var attempts = new AtomicInteger();
    var source = Uni.createFrom().<String>deferred(() -> {
      attempts.incrementAndGet();
      return Uni.createFrom().failure(new IllegalStateException("not a 429"));
    });

    assertThrows(
        IllegalStateException.class,
        () -> policy.applyRetry(URL, source).await().atMost(Duration.ofSeconds(5))
    );

    assertEquals(1, attempts.get());
  }

  @Test
  void idempotentRetryShouldRetryUnavailableServersAndConnectFailures() {
    assertTrue(CCloudHttpRetryPolicy.isRetryableForIdempotentRequest(
        new TransientServerErrorException(URL, 503, -1, new RuntimeException("503"))
    ));
    assertTrue(CCloudHttpRetryPolicy.isRetryableForIdempotentRequest(
        new CompletionException(new ConnectException("refused"))
    ));
    assertTrue(CCloudHttpRetryPolicy.isRetryableForIdempotentRequest(
        new UnknownHostException("api.confluent.cloud")
    ));
    assertTrue(CCloudHttpRetryPolicy.isRetryableForIdempotentRequest(
        new TooManyRequestsException(URL, 1)
    ));
  }

  @Test
  void idempotentRetryShouldOnlyRetry429sAnd5xxThrownDirectly() {
    // the Retry-After lookup and the unwrap on exhaustion read only the top-level exception
    assertFalse(CCloudHttpRetryPolicy.isRetryableForIdempotentRequest(new CompletionException(
        new TransientServerErrorException(URL, 503, 30, new RuntimeException("503"))
    )));
    assertFalse(CCloudHttpRetryPolicy.isRetryableForIdempotentRequest(
        new CompletionException(new TooManyRequestsException(URL, 30))
    ));
  }

  @Test
  void idempotentRetryShouldNotRetryTimeoutsOrTlsFailures() {
    assertFalse(CCloudHttpRetryPolicy.isRetryableForIdempotentRequest(
        new ConnectTimeoutException("connect timed out")
    ));
    assertFalse(CCloudHttpRetryPolicy.isRetryableForIdempotentRequest(
        new TimeoutException("no data for 20s")
    ));
    assertFalse(CCloudHttpRetryPolicy.isRetryableForIdempotentRequest(
        new SSLHandshakeException("bad certificate")
    ));
    assertFalse(CCloudHttpRetryPolicy.isRetryableForIdempotentRequest(
        new IllegalStateException("not a network failure")
    ));
    var refusedDuringTls = new ConnectException("refused");
    refusedDuringTls.initCause(new SSLHandshakeException("bad certificate"));
    assertFalse(CCloudHttpRetryPolicy.isRetryableForIdempotentRequest(refusedDuringTls));
    var dnsTimeout = new UnknownHostException("api.confluent.cloud");
    dnsTimeout.initCause(new TimeoutException("DNS query timed out"));
    assertFalse(CCloudHttpRetryPolicy.isRetryableForIdempotentRequest(dnsTimeout));
  }

  @Test
  void applyRetryShouldNotRetryConnectFailuresForNonIdempotentRequests() {
    shortenWaits();
    var attempts = new AtomicInteger();
    var source = Uni.createFrom().<String>deferred(() -> {
      attempts.incrementAndGet();
      return Uni.createFrom().failure(new ConnectException("refused"));
    });

    var thrown = assertThrows(
        CompletionException.class,
        () -> policy.applyRetry(URL, source).await().atMost(Duration.ofSeconds(5))
    );

    assertInstanceOf(ConnectException.class, thrown.getCause());

    assertEquals(1, attempts.get());
  }

  @Test
  void idempotentRetryShouldRetryAConnectFailureAtMostTwice() {
    // offline, every fetch would otherwise wait out the whole backoff before failing
    policy.initialBackoffMs = 1;
    policy.maxBackoffMs = 1;
    policy.maxRetries = 5;
    var attempts = new AtomicInteger();
    var source = Uni.createFrom().<String>deferred(() -> {
      attempts.incrementAndGet();
      return Uni.createFrom().failure(new UnknownHostException("api.confluent.cloud"));
    });

    assertThrows(
        CompletionException.class,
        () -> policy.applyIdempotentRetry(URL, null, source).await().atMost(Duration.ofSeconds(5))
    );

    assertEquals(3, attempts.get());
  }

  @Test
  void idempotentRetryShouldPropagateTheLastFailureWhenRetriesRunOut() {
    shortenWaits();
    var attempts = new AtomicInteger();
    var source = Uni.createFrom().<String>deferred(() -> Uni.createFrom().failure(
        new ConnectException("refused " + attempts.incrementAndGet())
    ));

    var thrown = assertThrows(
        CompletionException.class,
        () -> policy.applyIdempotentRetry(URL, null, source).await().atMost(Duration.ofSeconds(5))
    );

    assertEquals(3, attempts.get());
    // 1 try and shortenWaits' 2 retries
    assertEquals("refused 3", thrown.getCause().getMessage());
  }

  private Duration backoffWithoutRetryAfter(int retries) {
    return policy.nextDelay(retries, -1, NOW, FAR_DEADLINE, () -> 0.0).orElseThrow();
  }

  @Test
  void idempotentRetryShouldWaitAServerErrorsRetryAfterWithinTheBudget() {
    shortenWaits();
    var attempts = new AtomicInteger();
    var source = Uni.createFrom().<String>deferred(() -> attempts.incrementAndGet() == 1
        ? Uni.createFrom().failure(
            new TransientServerErrorException(URL, 503, 1, new RuntimeException("503"))
        )
        : Uni.createFrom().item("ok"));
    var started = System.nanoTime();

    var result = policy.applyIdempotentRetry(URL, null, source)
        .await().atMost(Duration.ofSeconds(5));

    var elapsed = Duration.ofNanos(System.nanoTime() - started);
    assertEquals("ok", result);
    assertEquals(2, attempts.get());
    // the 503's 1s Retry-After, not shortenWaits' 1ms backoff
    assertTrue(elapsed.toMillis() >= 1_000, "retried after only " + elapsed);
  }

  @Test
  void idempotentRetryShouldGiveUpAtOnceWhenAServerErrorsRetryAfterPassesTheBudget() {
    shortenWaits();
    var attempts = new AtomicInteger();
    var source = Uni.createFrom().<String>deferred(() -> {
      attempts.incrementAndGet();
      return Uni.createFrom().failure(
          // a 30s Retry-After is past shortenWaits' 5s budget, so it gives up without waiting
          new TransientServerErrorException(URL, 503, 30, new RuntimeException("503"))
      );
    });
    var started = System.nanoTime();

    assertThrows(
        TransientServerErrorException.class,
        () -> policy.applyIdempotentRetry(URL, null, source).await().atMost(Duration.ofSeconds(5))
    );

    var elapsed = Duration.ofNanos(System.nanoTime() - started);
    assertEquals(1, attempts.get());
    assertTrue(elapsed.toMillis() < 1_000, "waited " + elapsed);
  }

  private void shortenWaits() {
    policy.initialBackoffMs = 1;
    policy.maxBackoffMs = 1;
    policy.maxRetries = 2;
    policy.maxTotalMs = 5_000;
  }
}
