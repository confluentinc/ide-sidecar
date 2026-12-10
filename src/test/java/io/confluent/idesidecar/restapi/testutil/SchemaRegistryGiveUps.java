package io.confluent.idesidecar.restapi.testutil;

import io.confluent.idesidecar.restapi.clients.SidecarRestService;
import java.io.IOException;
import java.util.Map;

/**
 * Failures that {@link SidecarRestService} has already logged at ERROR as it gave up.
 */
public final class SchemaRegistryGiveUps {

  private SchemaRegistryGiveUps() {
  }

  /**
   * A refused connection with no retries left, logged as a give-up.
   */
  public static IOException loggedGiveUp() throws Exception {
    var restService = new SidecarRestService("http://localhost:1");
    restService.configure(Map.of("max.retries", 0));
    try {
      restService.getSchemaTypes();
    } catch (IOException e) {
      if (!SidecarRestService.loggedGivingUp(e)) {
        throw new AssertionError("the give-up wasn't logged", e);
      }
      return e;
    }
    throw new AssertionError("expected the connection to be refused");
  }
}
