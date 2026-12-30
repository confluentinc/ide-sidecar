package io.confluent.idesidecar.restapi.util;

import io.quarkus.logging.LoggingFilter;
import java.util.logging.Filter;
import java.util.logging.LogRecord;
import java.util.logging.SimpleFormatter;
import org.jboss.logmanager.ExtLogRecord.FormatStyle;
import org.jboss.logmanager.ExtLogRecord;

/**
 * Leaves the user info, query string and fragment of any URL out of each log line and the
 * exception attached to it (see {@link UriUtil#redactUrls}).
 */
@LoggingFilter(name = "redact-urls")
public final class RedactUrlsLogFilter implements Filter {

  @Override
  public boolean isLoggable(LogRecord record) {
    var message = record instanceof ExtLogRecord ext
        ? ext.getFormattedMessage()
        : new SimpleFormatter().formatMessage(record);
    if (message != null) {
      // log the text checked here, so formatting the parameters again can't differ from it
      var redacted = UriUtil.redactUrls(message);
      if (record instanceof ExtLogRecord ext) {
        ext.setMessage(redacted, FormatStyle.NO_FORMAT);
      } else {
        record.setMessage(redacted);
      }
      record.setParameters(null);
    }
    if (record.getThrown() != null) {
      record.setThrown(ExceptionUtil.withRedactedUrls(record.getThrown()));
    }
    return true;
  }
}
