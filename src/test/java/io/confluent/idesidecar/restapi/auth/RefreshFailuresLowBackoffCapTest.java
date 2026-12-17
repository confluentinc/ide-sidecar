package io.confluent.idesidecar.restapi.auth;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.confluent.idesidecar.restapi.testutil.NoAccessFilterProfile;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

// Quarkus, because the backoff cap is read from config when the class loads
@QuarkusTest
@TestProfile(RefreshFailuresLowBackoffCapTest.LowBackoffCapProfile.class)
class RefreshFailuresLowBackoffCapTest {

  /** {@link NoAccessFilterProfile} with the token refresh backoff capped at 5s. */
  public static class LowBackoffCapProfile extends NoAccessFilterProfile {

    @Override
    public Map<String, String> getConfigOverrides() {
      var overrides = new HashMap<>(super.getConfigOverrides());
      overrides.put("ide-sidecar.connections.ccloud.refresh-token.retry.max-backoff-seconds", "5");
      return overrides;
    }
  }

  @Test
  void slowFailedRefreshesShouldStillCountTowardGivingUp() {
    var first = Instant.parse("2026-11-06T12:00:00Z");
    // the next one starts on time: the first failure's 5s backoff after it ended
    var second = first.plusSeconds(35);

    // each refresh takes 30s to fail, far longer than the cap but nothing like a laptop sleep
    var failures = CCloudOAuthContext.RefreshFailures.NONE
        .after(first, first.plusSeconds(30), 0.0)
        .after(second, second.plusSeconds(30), 0.0);

    assertEquals(2, failures.attempts());
    assertEquals(first, failures.firstFailedAt());
    // at the default 60s cap this would pass either way, so check the profile took effect
    assertEquals(Duration.ofSeconds(5), CCloudOAuthConfig.TOKEN_REFRESH_MAX_BACKOFF);
  }
}
