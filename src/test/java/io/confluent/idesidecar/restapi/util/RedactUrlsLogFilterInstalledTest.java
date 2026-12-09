package io.confluent.idesidecar.restapi.util;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.confluent.idesidecar.restapi.testutil.LogCapture;
import io.quarkus.test.junit.QuarkusTest;
import java.util.Arrays;
import java.util.logging.Level;
import java.util.stream.Stream;
import org.jboss.logmanager.ExtHandler;
import org.jboss.logmanager.ExtLogRecord;
import org.jboss.logmanager.ExtLogRecord.FormatStyle;
import org.jboss.logmanager.LogContext;
import org.jboss.logmanager.handlers.ConsoleHandler;
import org.junit.jupiter.api.Test;

@QuarkusTest
class RedactUrlsLogFilterInstalledTest {

  @Test
  void theConsoleHandlerShouldRedactUrls() {
    var console = Arrays.stream(LogContext.getLogContext().getLogger("").getHandlers())
        .flatMap(h -> h instanceof ExtHandler ext ? Arrays.stream(ext.getHandlers()) : Stream.of(h))
        .filter(ConsoleHandler.class::isInstance)
        .findFirst()
        .orElseThrow();
    var record = new ExtLogRecord(Level.SEVERE, "GET %s failed", FormatStyle.PRINTF, "x");
    record.setParameters(new Object[]{"https://host/a?token=abc"});

    console.getFilter().isLoggable(record);

    assertEquals("GET https://host/a?<redacted> failed", LogCapture.message(record));
  }
}
