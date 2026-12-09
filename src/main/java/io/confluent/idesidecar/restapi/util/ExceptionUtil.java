package io.confluent.idesidecar.restapi.util;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Set;

/**
 * Utilities related to exception handling.
 */
public final class ExceptionUtil {

  private ExceptionUtil() {
  }

  /**
   * Extract the root cause of a throwable recursively.
   *
   * @param t the throwable
   * @return the root cause
   */
  public static Throwable unwrap(Throwable t) {
    if (t.getCause() != null) {
      return unwrap(t.getCause());
    }
    return t;
  }

  public static Throwable unwrapWithCombinedMessage(Throwable t) {
    if (t.getCause() != null) {
      return new Throwable(
          t.getMessage()
              + " caused by: "
              + unwrapWithCombinedMessage(t.getCause()).getMessage(),
          t.getCause()
      );
    }
    return t;
  }

  /**
   * {@code t} for logging, with {@link UriUtil#redactUrls} applied to each message in it: {@code t}
   * itself when no message changes, otherwise a copy of the chain that keeps each exception's type
   * name, stack trace and suppressed exceptions. The copies' own class shows as the type in JSON
   * logs, so those name the original type only in the text.
   */
  public static Throwable withRedactedUrls(Throwable t) {
    return quotesAUrl(t, newVisitedSet()) ? redacted(t, new IdentityHashMap<>()) : t;
  }

  private static Set<Throwable> newVisitedSet() {
    return Collections.newSetFromMap(new IdentityHashMap<>());
  }

  private static boolean quotesAUrl(Throwable t, Set<Throwable> visited) {
    // a cause or suppressed chain can loop back on itself
    if (t == null || !visited.add(t)) {
      return false;
    }
    var message = t.getMessage();
    if (message != null && !message.equals(UriUtil.redactUrls(message))) {
      return true;
    }
    for (var suppressed : t.getSuppressed()) {
      if (quotesAUrl(suppressed, visited)) {
        return true;
      }
    }
    return quotesAUrl(t.getCause(), visited);
  }

  private static Throwable redacted(Throwable t, Map<Throwable, Throwable> copies) {
    if (t == null) {
      return null;
    }
    var existing = copies.get(t);
    if (existing != null) {
      return existing;
    }
    var copy = new RedactedThrowable(t.getClass().getName(), UriUtil.redactUrls(t.getMessage()));
    copy.setStackTrace(t.getStackTrace());
    copies.put(t, copy);
    var cause = redacted(t.getCause(), copies);
    if (cause != null && cause != copy) {
      copy.initCause(cause);
    }
    for (var suppressed : t.getSuppressed()) {
      var suppressedCopy = redacted(suppressed, copies);
      if (suppressedCopy != null && suppressedCopy != copy) {
        copy.addSuppressed(suppressedCopy);
      }
    }
    return copy;
  }

  /**
   * A logged stand-in for another exception, printed under that exception's type name.
   */
  private static final class RedactedThrowable extends Exception {

    private static final long serialVersionUID = 1L;

    private final String description;

    RedactedThrowable(String type, String message) {
      // no cause yet, so the copy of the cause can be set later
      super(message);
      this.description = message == null ? type : type + ": " + message;
    }

    @Override
    public String toString() {
      return description;
    }
  }
}
