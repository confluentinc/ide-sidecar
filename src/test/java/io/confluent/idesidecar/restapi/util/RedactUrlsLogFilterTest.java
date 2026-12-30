package io.confluent.idesidecar.restapi.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.confluent.idesidecar.restapi.testutil.LogCapture;
import java.util.logging.Level;
import org.jboss.logmanager.ExtLogRecord;
import org.jboss.logmanager.ExtLogRecord.FormatStyle;
import org.junit.jupiter.api.Test;

class RedactUrlsLogFilterTest {

  private final RedactUrlsLogFilter filter = new RedactUrlsLogFilter();

  @Test
  void shouldRedactUrlsInTheMessageAndTheAttachedException() {
    var record = new ExtLogRecord(Level.SEVERE, "Proxied %s %s failed", FormatStyle.PRINTF, "x");
    record.setParameters(new Object[]{"GET", "https://host/a?token=abc"});
    record.setThrown(new IllegalStateException(
        "redirect to https://host/next?token=abc failed",
        new IllegalArgumentException(
            "Illegal character in query at index 10: /next?token=abc def"
        )
    ));

    assertTrue(filter.isLoggable(record));

    assertEquals("Proxied GET https://host/a?<redacted> failed", LogCapture.message(record));
    assertEquals(
        "java.lang.IllegalStateException: redirect to https://host/next?<redacted> failed",
        record.getThrown().toString()
    );
    assertEquals(
        "java.lang.IllegalArgumentException: "
            + "Illegal character in query at index 10: /next?<redacted>",
        record.getThrown().getCause().toString()
    );
  }

  @Test
  void shouldLeaveARecordWithoutUrlsAlone() {
    var thrown = new IllegalStateException("connection reset");
    var record = new ExtLogRecord(Level.SEVERE, "Request %s failed", FormatStyle.PRINTF, "x");
    record.setParameters(new Object[]{"GET https://host/a"});
    record.setThrown(thrown);

    assertTrue(filter.isLoggable(record));

    assertEquals("Request GET https://host/a failed", LogCapture.message(record));
    // the same exception, so JSON logs keep its type
    assertSame(thrown, record.getThrown());
  }

  @Test
  void shouldLogTheMessageItChecked() {
    var record = new ExtLogRecord(Level.INFO, "Fetched %s", FormatStyle.PRINTF, "x");
    record.setParameters(new Object[]{"https://host/a"});

    filter.isLoggable(record);

    // already formatted, so a later formatting pass can't differ from what was checked
    assertEquals(null, record.getParameters());
    assertEquals("Fetched https://host/a", LogCapture.message(record));
  }

  @Test
  void shouldSurviveAnExceptionChainThatLoopsBack() {
    var outer = new IllegalStateException("redirect to https://host/next?token=abc failed");
    var inner = new IllegalArgumentException("wrapped", outer);
    outer.addSuppressed(inner);
    var record = new ExtLogRecord(Level.SEVERE, "failed", FormatStyle.NO_FORMAT, "x");
    record.setThrown(outer);

    assertTrue(filter.isLoggable(record));

    assertEquals(
        "java.lang.IllegalStateException: redirect to https://host/next?<redacted> failed",
        record.getThrown().toString()
    );
  }
}
