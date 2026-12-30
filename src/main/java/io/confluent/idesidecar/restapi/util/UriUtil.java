package io.confluent.idesidecar.restapi.util;

import io.quarkus.logging.Log;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.ws.rs.core.UriInfo;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * Utility class for working with URIs.
 */
@ApplicationScoped
public class UriUtil {

  public static final String QUERY_PARAMETER_PREFIX = "?";

  public static final String QUERY_PARAMETER_DELIMITER_VALUE = "&";

  public static final String QUERY_PARAMETER_ENTRY_FORMAT = "%s=%s";

  private static final String INVALID_URI = "Invalid URI: ";

  /**
   * What comes before the input a URI or URL parse error quotes whole, to the end of the line.
   */
  private static final String PARSE_ERROR = "(?:at index \\d+|no protocol|Invalid URI): ";

  private static final Pattern PARSE_ERROR_INPUT = Pattern.compile(PARSE_ERROR);

  /**
   * The query or fragment of a URL a parse error quotes, to the end of the line, since a malformed
   * one can contain spaces.
   */
  private static final Pattern PARSE_ERROR_QUERY =
      Pattern.compile("(" + PARSE_ERROR + "\\S*?)([?#]).*");

  /**
   * The path in a Schema Registry conflict, such as {@code at path '#/properties/address'} or, from
   * 7.3 and older, {@code jsonPath='#/properties/address'}. It looks like a URL fragment, but says
   * which part of the schema to fix.
   */
  private static final String SCHEMA_PATH =
      "(?<=(?:\\bat (?:path:? )?|\\b(?:json|full)Path=)')#/[^'\"<>#=&?\\r\\n]*'";

  /**
   * A {@code ?} or {@code #} after other text, or one that starts a {@code key=value} (the key
   * maybe percent- or form-encoded), to the next whitespace, double quote or angle bracket. An
   * apostrophe is valid in a URL, so it doesn't end one. Skips a {@link #SCHEMA_PATH}.
   */
  private static final Pattern QUERY_OR_FRAGMENT = Pattern.compile(
      "(?!" + SCHEMA_PATH + ")"
          + "(?:(?<=[^\\s\"<>])|(?=[?#][\\w.%+-]+=))([?#])[^\\s\"<>]+");

  /**
   * {@code text} with the user info, query string and fragment of each URL in it left out, for an
   * exception message that may quote a URL, such as a URI parse error.
   */
  public static String redactUrls(String text) {
    if (text == null) {
      return null;
    }
    var redacted = withoutUserInfo(withoutParseErrorUserInfo(text));
    redacted = PARSE_ERROR_QUERY.matcher(redacted).replaceAll("$1$2<redacted>");
    return QUERY_OR_FRAGMENT.matcher(redacted).replaceAll("$1<redacted>");
  }

  /**
   * {@code text} without the user info of each URL a parse error quotes: from its {@code //} up to
   * the last {@code @} before a query, a fragment or the end of the line, since a malformed
   * password can hold a space, a quote or an angle bracket, which end user info elsewhere.
   */
  private static String withoutParseErrorUserInfo(String text) {
    var input = PARSE_ERROR_INPUT.matcher(text);
    var result = new StringBuilder();
    int copied = 0;
    for (int from = 0; from < text.length() && input.find(from); ) {
      int lineEnd = input.end();
      while (lineEnd < text.length() && text.charAt(lineEnd) != '\n'
          && text.charAt(lineEnd) != '\r') {
        lineEnd++;
      }
      int queryStart = input.end();
      while (queryStart < lineEnd && text.charAt(queryStart) != '?'
          && text.charAt(queryStart) != '#') {
        queryStart++;
      }
      // only up to this line's query, so each line is scanned once
      int slashes = input.end();
      while (slashes + 1 < queryStart
          && (text.charAt(slashes) != '/' || text.charAt(slashes + 1) != '/')) {
        slashes++;
      }
      if (slashes + 2 < queryStart) {
        int lastAt = queryStart - 1;
        while (lastAt >= slashes + 2 && text.charAt(lastAt) != '@') {
          lastAt--;
        }
        if (lastAt >= slashes + 2) {
          result.append(text, copied, slashes + 2);
          copied = lastAt + 1;
        }
      }
      // the rest of the line is this error's input, not another error
      from = lineEnd;
    }
    return copied == 0 ? text : result.append(text, copied, text.length()).toString();
  }

  /**
   * {@code text} without the user info of each URL: everything after {@code //} up to the last
   * {@code @} before whitespace, a quote, an angle bracket, a query or a fragment, since a
   * malformed password can hold a {@code /} or an {@code @}, but an {@code @} in a query or
   * fragment (an email address) isn't user info. A raw {@code ?} or {@code #} in a password isn't
   * valid, so the part of the password before it shows. A path with an {@code @} loses its host
   * too, which costs detail, never a secret. A single scan, since a regex that retries at each
   * {@code //} in a long run of slashes takes quadratic time.
   */
  private static String withoutUserInfo(String text) {
    var result = new StringBuilder();
    int copied = 0;
    for (int from = text.indexOf("//"); from >= 0; ) {
      int start = from + 2;
      int end = start;
      int lastAt = -1;
      for (; end < text.length() && !endsUserInfo(text.charAt(end)); end++) {
        if (text.charAt(end) == '@') {
          lastAt = end;
        }
      }
      if (lastAt >= 0) {
        result.append(text, copied, start);
        copied = lastAt + 1;
      }
      // a later // in the same run can't reach an @ this one didn't
      from = text.indexOf("//", Math.max(end, from + 1));
    }
    return copied == 0 ? text : result.append(text, copied, text.length()).toString();
  }

  private static boolean endsUserInfo(char c) {
    return switch (c) {
      case ' ', '\t', '\n', '\u000B', '\f', '\r', '"', '<', '>', '?', '#' -> true;
      default -> false;
    };
  }

  /**
   * The URI without its user info, query string or fragment, which can carry a password, an email
   * address or a token. Every URL in a log line, exception message or user-facing error goes
   * through this.
   */
  public static String withoutQuery(String uri) {
    var withoutQuery = uri.split("[?#]", 2)[0];
    var authority = withoutQuery.indexOf("//");
    if (authority < 0) {
      return withoutQuery;
    }
    var path = withoutQuery.indexOf('/', authority + 2);
    var userInfoEnd = withoutQuery.lastIndexOf('@', path < 0 ? withoutQuery.length() : path);
    return userInfoEnd < authority
        ? withoutQuery
        : withoutQuery.substring(0, authority + 2) + withoutQuery.substring(userInfoEnd + 1);
  }

  /**
   * Flattens the query parameters from a UriInfo object and returns them as a String. Values of
   * query parameters are automatically encoded.
   *
   * @param uriInfo The UriInfo object.
   * @return The flattened parameters as a String.
   */
  public String getFlattenedQueryParameters(UriInfo uriInfo) {
    var flattenedParameters = uriInfo.getQueryParameters()
        .entrySet()
        .stream()
        .map(queryParameter ->
            // Query parameters might hold multiple values, so we need to flatten them, too.
            // Example: ?foo[]=bar&foo[]=baz
            queryParameter.getValue().stream()
                .map(value ->
                    String.format(
                        QUERY_PARAMETER_ENTRY_FORMAT,
                        queryParameter.getKey(),
                        encodeUri(value))
                )
                .collect(Collectors.joining(QUERY_PARAMETER_DELIMITER_VALUE))
        )
        .collect(Collectors.joining(QUERY_PARAMETER_DELIMITER_VALUE));

    return QUERY_PARAMETER_PREFIX.concat(flattenedParameters);
  }

  /**
   * Encodes a URI stored in a String.
   *
   * @param rawUri The raw URI.
   * @return The encoded URI.
   */
  public String encodeUri(String rawUri) {
    return URLEncoder.encode(
        rawUri,
        StandardCharsets.UTF_8);
  }

  public String combine(String baseUrl, String relativePath) {
    try {
      // Create a URI from the base URL
      URI baseUri = new URI(baseUrl);

      URI relativeUri = new URI(relativePath);

      // Resolve the relative URI against the base URI
      URI resolvedUri = baseUri.resolve(relativeUri);
      // Return the resolved URI as a string
      return resolvedUri.toString();
    } catch (URISyntaxException e) {
      Log.error("Could not combine invalid URIs", e);
      throw new IllegalArgumentException(INVALID_URI + baseUrl);
    }
  }

  public String getHost(String uri) {
    try {
      return new URI(uri).getHost();
    } catch (URISyntaxException e) {
      Log.error("Could not extract host from invalid URI", e);
      throw new IllegalArgumentException(INVALID_URI + uri);
    }
  }

  public String getHostAndPort(String uri) {
    return getHostAndPort(uri, -1);
  }

  public String getHostAndPort(String uri, int defaultPort) {
    try {
      URI parsedUri = new URI(uri);
      return getHostAndPort(parsedUri, defaultPort);
    } catch (URISyntaxException e) {
      Log.error("Could not extract host and port from invalid URI", e);
      throw new IllegalArgumentException(INVALID_URI + uri);
    }
  }

  public String getHostAndPort(URI uri) {
    return getHostAndPort(uri, -1);
  }

  public String getHostAndPort(URI uri, int defaultPort) {
    var builder = new StringBuilder();
    builder.append(uri.getHost());
    if (uri.getPort() > 0) {
      builder.append(":").append(uri.getPort());
    } else if (defaultPort > 0) {
      builder.append(":").append(defaultPort);
    }
    return builder.toString();
  }

  /**
   * Extracts the path from a URI, including the query string if present.
   */
  public String getPath(String uri) {
    try {
      URI parsedUri = new URI(uri);
      return parsedUri.getPath() + (parsedUri.getQuery() != null ? "?" + parsedUri.getQuery() : "");
    } catch (URISyntaxException e) {
      Log.error("Could not extract path from invalid URI", e);
      throw new IllegalArgumentException(INVALID_URI + uri);
    }
  }
}
