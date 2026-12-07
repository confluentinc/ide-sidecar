package io.confluent.idesidecar.restapi.resources;

import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static io.confluent.idesidecar.restapi.testutil.QueryResourceUtil.queryGraphQLRaw;
import static io.confluent.idesidecar.restapi.testutil.ShortRetryBudgetProfile.BUDGET_MS;
import static io.confluent.idesidecar.restapi.testutil.ShortRetryBudgetProfile.REQUEST_TIMEOUT_MS;
import static io.confluent.idesidecar.restapi.testutil.ShortRetryBudgetProfile.RETRY_AFTER_SECONDS;
import static org.hamcrest.Matchers.containsString;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.github.tomakehurst.wiremock.client.ResponseDefinitionBuilder;
import com.github.tomakehurst.wiremock.client.WireMock;
import com.github.tomakehurst.wiremock.stubbing.Scenario;
import io.confluent.idesidecar.restapi.models.ConnectionSpec.ConnectionType;
import io.confluent.idesidecar.restapi.testutil.ShortRetryBudgetProfile;
import io.confluent.idesidecar.restapi.util.CCloudApiRateLimiter;
import io.confluent.idesidecar.restapi.util.CCloudHttpRetryPolicy;
import io.quarkiverse.wiremock.devservice.ConnectWireMock;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import jakarta.inject.Inject;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.jboss.logmanager.ExtLogRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A CCloud retry that starts late in its budget ends when the budget does, instead of running to
 * its own request timeout after the caller has been told it failed.
 */
@QuarkusTest
@ConnectWireMock
@TestProfile(ShortRetryBudgetProfile.class)
class CCloudRetryBudgetCutoffTest extends ConfluentQueryResourceTestBase {

  private static final String CONNECTION_ID = "ccloud-budget-cutoff-test";
  private static final String ENVIRONMENTS_QUERY = """
      {
        ccloudConnectionById(id: "%s") {
          environments {
            id
          }
        }
      }
      """.formatted(CONNECTION_ID);
  // the retry policy and the request deadline both log under this package
  private static final Logger UTIL_LOGGER =
      Logger.getLogger(CCloudHttpRetryPolicy.class.getPackageName());
  /** Scheduling slack for "ends with the budget". */
  private static final long SLACK_MS = 500;

  @Inject
  CCloudApiRateLimiter rateLimiter;

  private String bearerToken;

  @BeforeEach
  void setup() {
    super.setup();
    rateLimiter.reset();
    ccloudTestUtil.createAuthedConnection(CONNECTION_ID, "Budget Cutoff", ConnectionType.CCLOUD);
    bearerToken = ccloudTestUtil.getControlPlaneToken(CONNECTION_ID);
  }

  @Test
  void aLateRetryShouldEndWithTheBudget() throws Exception {
    // a 429 whose Retry-After leaves the retry less than a request timeout, then a stall
    stubEnvironments(Scenario.STARTED, "stalled", WireMock.aResponse()
        .withStatus(429)
        .withHeader("Retry-After", String.valueOf(RETRY_AFTER_SECONDS)));
    stubEnvironments("stalled", "stalled", WireMock.aResponse()
        .withStatus(200)
        .withFixedDelay((int) (BUDGET_MS + REQUEST_TIMEOUT_MS)));
    var logs = new CopyOnWriteArrayList<LogRecord>();
    var capture = capture(logs);
    UTIL_LOGGER.addHandler(capture);
    var started = Instant.now();

    Instant answered;
    try {
      queryGraphQLRaw(ENVIRONMENTS_QUERY)
          .body("errors[0].message", containsString("budget"));
      answered = Instant.now();
      // past when the retry's own request timeout would have ended
      Thread.sleep(REQUEST_TIMEOUT_MS);
    } finally {
      UTIL_LOGGER.removeHandler(capture);
    }

    var tookMs = Duration.between(started, answered).toMillis();
    assertTrue(tookMs < BUDGET_MS + SLACK_MS, "answered after " + tookMs + "ms");
    var errors = logs.stream().filter(r -> r.getLevel().intValue() >= Level.SEVERE.intValue());
    assertEquals(1, errors.count(), () -> "expected one give-up ERROR: " + messages(logs));
    var late = logs.stream()
        .filter(r -> r.getInstant().isAfter(answered.plusMillis(SLACK_MS)))
        .toList();
    assertTrue(late.isEmpty(), () -> "logged after the caller was answered: " + messages(late));
  }

  private void stubEnvironments(
      String state, String nextState, ResponseDefinitionBuilder response
  ) {
    wireMock.register(
        WireMock
            .get(uriUtil.getPath(envListUri))
            .inScenario("budget-cutoff")
            .withHeader("Authorization", equalTo("Bearer %s".formatted(bearerToken)))
            .whenScenarioStateIs(state)
            .willReturn(response)
            .willSetStateTo(nextState)
    );
  }

  private static Handler capture(List<LogRecord> logs) {
    return new Handler() {
      @Override
      public void publish(LogRecord record) {
        if (record.getLevel().intValue() >= Level.WARNING.intValue()) {
          logs.add(record);
        }
      }

      @Override
      public void flush() {
      }

      @Override
      public void close() {
      }
    };
  }

  private static List<String> messages(List<LogRecord> logs) {
    return logs.stream()
        .map(r -> r instanceof ExtLogRecord ext ? ext.getFormattedMessage() : r.getMessage())
        .toList();
  }
}
