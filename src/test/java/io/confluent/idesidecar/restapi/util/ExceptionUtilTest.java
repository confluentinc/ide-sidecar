package io.confluent.idesidecar.restapi.util;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

class ExceptionUtilTest {

  @Test
  void withRedactedUrlsShouldRedactEveryMessageAndKeepTypesAndStackTraces() {
    var cause = new IllegalArgumentException(
        "Illegal character in query at index 5: /next?token=abc def"
    );
    var failure = new RuntimeException("redirect to /next?token=abc failed", cause);

    var redacted = ExceptionUtil.withRedactedUrls(failure);

    assertEquals(
        "java.lang.RuntimeException: redirect to /next?<redacted> failed", redacted.toString()
    );
    assertEquals(
        "java.lang.IllegalArgumentException: "
            + "Illegal character in query at index 5: /next?<redacted>",
        redacted.getCause().toString()
    );
    assertArrayEquals(failure.getStackTrace(), redacted.getStackTrace());
  }
}
