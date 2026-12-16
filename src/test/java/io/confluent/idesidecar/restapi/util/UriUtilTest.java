package io.confluent.idesidecar.restapi.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import jakarta.ws.rs.core.MultivaluedHashMap;
import jakarta.ws.rs.core.UriInfo;
import java.net.URI;
import java.net.URISyntaxException;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

@QuarkusTest
public class UriUtilTest {

  @Inject
  UriUtil uriUtil;

  @Test
  void redactUrlsShouldLeaveTheQueryUserInfoAndFragmentOutOfEachUrl() {
    // a URI parse error quotes the input whole, where a malformed query can contain spaces
    assertRedacted(
        "Illegal character in query at index 15: /next?token=abc def",
        "Illegal character in query at index 15: /next?<redacted>"
    );
    assertRedacted(
        "Illegal character in query at index 0: ?token=abc def",
        "Illegal character in query at index 0: ?<redacted>"
    );
    assertRedacted(
        "GET https://user:p@ss@host:8443/a/b#frag", "GET https://host:8443/a/b#<redacted>"
    );
    assertRedacted("https://key:se/cret@host:8081/x", "https://host:8081/x");
    // a raw # isn't allowed in a password, so it ends the user info as in a fragment
    assertRedacted("https://key:p#ss@host/x", "https://key:p#<redacted>");
    assertRedacted("http://[::1]?token=abc", "http://[::1]?<redacted>");
    assertRedacted("x~?token=abc and more", "x~?<redacted> and more");
    assertRedacted("f(a)?token=abc", "f(a)?<redacted>");
    assertRedacted("body \"?code=abc\" rejected", "body \"?<redacted>\" rejected");
    assertRedacted(
        "body \"?access%5Ftoken=abc\" rejected", "body \"?<redacted>\" rejected");
    // a form-encoded space in the first key
    assertRedacted(
        "body \"?access+token=abc\" rejected", "body \"?<redacted>\" rejected");
    assertRedacted(
        "HTTP Request to /x?y=1 failed, error id: abc",
        "HTTP Request to /x?<redacted> failed, error id: abc"
    );
    // an @ in the query isn't user info, so the query is still redacted
    assertRedacted(
        "https://registry.example/subjects?email=alice@example.com&token=secret",
        "https://registry.example/subjects?<redacted>"
    );
    assertRedacted(
        "https://registry.example/subjects#email=alice@example.com&token=secret",
        "https://registry.example/subjects#<redacted>"
    );
    // an apostrophe is valid in user info, a query and a fragment
    assertRedacted(
        "https://alice:pa'ss@registry.example/subjects", "https://registry.example/subjects"
    );
    assertRedacted(
        "GET /subjects?filter=O'Reilly&token=secret failed", "GET /subjects?<redacted> failed"
    );
    assertRedacted("https://h/p#a'b&token=secret", "https://h/p#<redacted>");
    // user info runs to the last @, so a path with one loses its host too
    assertRedacted("http://host:1/a@b", "http://b");
    // a parse error quotes its input whole, so its user info can hold a space or a bracket
    assertRedacted(
        "Illegal character in authority at index 8: https://user:my secret@host/x",
        "Illegal character in authority at index 8: https://host/x"
    );
    assertRedacted(
        "Illegal character in authority at index 8: https://us<er:pw@host/x?a=b c",
        "Illegal character in authority at index 8: https://host/x?<redacted>"
    );
    assertRedacted("no protocol: h/p?token=a b", "no protocol: h/p?<redacted>");
    assertRedacted("Invalid URI: https://h/p?token=a b", "Invalid URI: https://h/p?<redacted>");
    assertRedacted("connection reset", "connection reset");
    assertRedacted("Is it up? Not yet", "Is it up? Not yet");
    assertRedacted("attempt #2 failed", "attempt #2 failed");
    assertEquals(null, UriUtil.redactUrls(null));
  }

  @Test
  void redactUrlsShouldTakeLinearTimeOnALongRunOfSlashes() {
    // the log filter redacts every line on the logging thread, so a hostile line mustn't stall it
    var slashes = "/".repeat(100_000);
    var repeatedHosts = "//a".repeat(30_000);
    var repeatedParseErrors = "at index 1: //a ".repeat(10_000);
    var parseErrorLines = "at index 0: a\n".repeat(30_000);

    assertTimeoutPreemptively(Duration.ofSeconds(1), () -> {
      assertEquals(slashes, UriUtil.redactUrls(slashes));
      assertEquals(repeatedHosts, UriUtil.redactUrls(repeatedHosts));
      assertEquals(repeatedParseErrors, UriUtil.redactUrls(repeatedParseErrors));
      assertEquals(parseErrorLines, UriUtil.redactUrls(parseErrorLines));
    });
  }

  private static void assertRedacted(String text, String expected) {
    assertEquals(expected, UriUtil.redactUrls(text));
    // so a second log handler leaves it alone
    assertEquals(expected, UriUtil.redactUrls(expected));
  }

  @Test
  void withoutQueryShouldKeepOnlyTheSchemeHostAndPath() {
    var base = "https://api.confluent.cloud/org/v2/environments";

    assertEquals(base, UriUtil.withoutQuery(base));
    assertEquals(base, UriUtil.withoutQuery(base + "?page_token=abc&email=a@b.c"));
    assertEquals(base, UriUtil.withoutQuery(base + "#section"));
    assertEquals(base, UriUtil.withoutQuery(base + "?a=b#c?d"));
    assertEquals(
        "https://sr.example.com:8081/subjects",
        UriUtil.withoutQuery("https://user:p@ss@sr.example.com:8081/subjects?x=y")
    );
    assertEquals("http://host:1/a@b", UriUtil.withoutQuery("http://host:1/a@b"));
    assertEquals("/subjects/a/versions", UriUtil.withoutQuery("/subjects/a/versions?x=@"));
  }

  @Test
  void getFlattenedQueryParametersShouldFlattenedAndEscapedParameters() {
    var queryParameters = new MultivaluedHashMap<String, String>();
    queryParameters.put("email", List.of("dtx@confluent.io"));
    queryParameters.put("scope[]", List.of("email", "offline"));
    UriInfo uriInfo = Mockito.mock(UriInfo.class);
    Mockito.when(uriInfo.getQueryParameters()).thenReturn(queryParameters);

    var flattenedQueryParameters = uriUtil.getFlattenedQueryParameters(uriInfo);

    Assertions.assertTrue(flattenedQueryParameters.startsWith("?"));
    // The order of the query parameters is non-deterministic, so we can't use
    // Assertions.assertEquals(expected, actual)
    Assertions.assertTrue(flattenedQueryParameters.contains("scope[]=email"));
    Assertions.assertTrue(flattenedQueryParameters.contains("scope[]=offline"));
    Assertions.assertTrue(flattenedQueryParameters.contains("email=dtx%40confluent.io"));
    // We expect two joining ampersands because we have three query parameters
    var numberOfAmpersands = flattenedQueryParameters.chars()
        .filter(character -> character == '&').count();
    assertEquals(2, numberOfAmpersands);
  }

  @Test
  void getEncodeUriShouldEscapeSpecialCharacters() {
    var expectedResult = "dtx%40confluent.io";

    var encodedUri = uriUtil.encodeUri("dtx@confluent.io");

    assertEquals(expectedResult, encodedUri);
  }

  @Test
  void shouldReturnHostnameAndPortForUriWithoutPort() throws URISyntaxException {
    var uri = "http://localhost";
    var expected = "localhost";
    assertEquals(expected, uriUtil.getHostAndPort(uri));
    assertEquals(expected, uriUtil.getHostAndPort(new URI(uri)));
  }

  @Test
  void shouldReturnHostnameAndPortForUriWithoutPortButWithDefaultPort() throws URISyntaxException {
    var uri = "http://localhost:80";
    var expected = "localhost:80";
    assertEquals(expected, uriUtil.getHostAndPort(uri, 443));
    assertEquals(expected, uriUtil.getHostAndPort(new URI(uri), 443));

    uri = "http://localhost";
    assertEquals(expected, uriUtil.getHostAndPort(uri, 80));
    assertEquals(expected, uriUtil.getHostAndPort(new URI(uri), 80));
  }

  @Test
  void shouldReturnHostnameAndPortForUriWithPort() throws URISyntaxException {
    var uri = "http://localhost:8082";
    var expected = "localhost:8082";
    assertEquals(expected, uriUtil.getHostAndPort(uri));
    assertEquals(expected, uriUtil.getHostAndPort(new URI(uri)));
  }

  @Test
  void testCombineWithoutLeadingSlashInRelativePath() {
    String baseUrl = "https://flink.us-west-2.aws.confluent.cloud";
    String relativePath = "test";

    String result = uriUtil.combine(baseUrl, relativePath);

    assertEquals("https://flink.us-west-2.aws.confluent.cloud/test", result);
  }

  @Test
  void testCombineWithLeadingSlashInRelativePath() {
    String baseUrl = "https://flink.us-west-2.aws.confluent.cloud";
    String relativePath = "/test";

    String result = uriUtil.combine(baseUrl, relativePath);

    assertEquals("https://flink.us-west-2.aws.confluent.cloud/test", result);
  }

  @Test
  void testCombineWithTrailingSlashInBaseUrl() {
    String baseUrl = "https://flink.us-west-2.aws.confluent.cloud/";
    String relativePath = "test";

    String result = uriUtil.combine(baseUrl, relativePath);

    assertEquals("https://flink.us-west-2.aws.confluent.cloud/test", result);
  }

  @Test
  void testCombineWithBothSlashes() {
    String baseUrl = "https://flink.us-west-2.aws.confluent.cloud";
    String relativePath = "/test";

    String result = uriUtil.combine(baseUrl, relativePath);

    assertEquals("https://flink.us-west-2.aws.confluent.cloud/test", result);
  }
}
