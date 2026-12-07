package io.confluent.idesidecar.restapi.testutil;

import java.util.HashMap;
import java.util.Map;

/**
 * {@link NoAccessFilterProfile} with a CCloud retry budget a retry can't fit a whole request
 * timeout into, so a late retry has to end with the budget.
 */
public class ShortRetryBudgetProfile extends NoAccessFilterProfile {

  public static final long REQUEST_TIMEOUT_MS = 2_000;
  public static final long BUDGET_MS = 3_000;
  /** Ends inside the budget, leaving less than a request timeout for the retry. */
  public static final int RETRY_AFTER_SECONDS = 2;

  @Override
  public Map<String, String> getConfigOverrides() {
    var overrides = new HashMap<>(super.getConfigOverrides());
    overrides.put(
        "ide-sidecar.webclient.request-timeout-seconds", String.valueOf(REQUEST_TIMEOUT_MS / 1000)
    );
    overrides.put(
        "ide-sidecar.connections.ccloud.rate-limit.retry.max-total-ms", String.valueOf(BUDGET_MS)
    );
    return overrides;
  }
}
