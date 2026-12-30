package io.confluent.idesidecar.restapi.testutil;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.jboss.logmanager.ExtLogRecord;

/**
 * Collects what a logger (and its children) logs until closed. Code that logs through
 * {@code io.quarkus.logging.Log} logs under its class's name, and an inner class under its own,
 * so capture the package to see both.
 */
public final class LogCapture implements AutoCloseable {

  private final Logger logger;
  private final List<LogRecord> records = new CopyOnWriteArrayList<>();
  private final Handler handler = new Handler() {
    @Override
    public void publish(LogRecord record) {
      records.add(record);
    }

    @Override
    public void flush() {
    }

    @Override
    public void close() {
    }
  };

  private LogCapture(String loggerName) {
    this.logger = Logger.getLogger(loggerName);
    logger.addHandler(handler);
  }

  /**
   * Capture what {@code type} logs.
   */
  public static LogCapture of(Class<?> type) {
    return new LogCapture(type.getName());
  }

  /**
   * Capture what every class in {@code type}'s package logs.
   */
  public static LogCapture ofPackage(Class<?> type) {
    return new LogCapture(type.getPackageName());
  }

  public List<LogRecord> records() {
    return List.copyOf(records);
  }

  /**
   * The messages logged at {@code level} or above, formatted.
   */
  public List<String> messagesAtLeast(Level level) {
    return records.stream()
        .filter(r -> r.getLevel().intValue() >= level.intValue())
        .map(LogCapture::message)
        .toList();
  }

  /**
   * The messages logged at exactly {@code level}, formatted.
   */
  public List<String> messages(Level level) {
    return records.stream()
        .filter(r -> r.getLevel().equals(level))
        .map(LogCapture::message)
        .toList();
  }

  /**
   * {@code record}'s message with its parameters filled in.
   */
  public static String message(LogRecord record) {
    return record instanceof ExtLogRecord ext ? ext.getFormattedMessage() : record.getMessage();
  }

  @Override
  public void close() {
    logger.removeHandler(handler);
  }
}
