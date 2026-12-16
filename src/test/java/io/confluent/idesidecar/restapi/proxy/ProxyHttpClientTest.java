package io.confluent.idesidecar.restapi.proxy;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.confluent.idesidecar.restapi.connections.CCloudConnectionState;
import io.confluent.idesidecar.restapi.exceptions.Failure;
import io.confluent.idesidecar.restapi.testutil.LogCapture;
import io.confluent.idesidecar.restapi.util.RedactUrlsLogFilter;
import io.confluent.idesidecar.restapi.util.WebClientFactory;
import io.netty.channel.ConnectTimeoutException;
import io.netty.handler.codec.dns.DefaultDnsQuestion;
import io.netty.handler.codec.dns.DnsRecordType;
import io.netty.resolver.dns.DnsNameResolverTimeoutException;
import io.quarkus.test.junit.QuarkusTest;
import io.vertx.core.MultiMap;
import io.vertx.core.Vertx;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.impl.NoStackTraceTimeoutException;
import jakarta.inject.Inject;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

// Quarkus, because the code under test logs through io.quarkus.logging.Log
@QuarkusTest
class ProxyHttpClientTest {

  private static final String HOST = "pkc-123.us-west-2.aws.confluent.cloud";
  private static final String URL = "https://" + HOST + "/kafka/v3/x";
  // production's request-timeout-seconds default
  private static final Duration TIMEOUT = Duration.ofSeconds(20);
  // vert.x's message at that timeout
  private static final String REQUEST_TIMEOUT_MESSAGE =
      "The timeout period of 20000ms has been exceeded";
  // netty's message at production's 10s connect-timeout-seconds
  private static final String CONNECT_TIMEOUT_MESSAGE = "connection timed out after 10000 ms";

  @Inject
  WebClientFactory webClientFactory;

  @Inject
  Vertx vertx;

  @Test
  void toFailureShouldReturnGatewayTimeoutWhenServerStalls() {
    var failure = ProxyHttpClient.toFailure(
        context(URL),
        new NoStackTraceTimeoutException(REQUEST_TIMEOUT_MESSAGE),
        TIMEOUT
    );

    assertEquals("504", failure.status());
    assertEquals("proxy_timeout", failure.errors().get(0).code());
    assertEquals(HOST + " didn't respond within 20s", failure.title());
  }

  @Test
  void toFailureShouldReturnGatewayTimeoutForAWrappedTimeout() {
    var failure = ProxyHttpClient.toFailure(
        context(URL),
        new CompletionException(
            new NoStackTraceTimeoutException(REQUEST_TIMEOUT_MESSAGE)
        ),
        TIMEOUT
    );

    assertEquals("504", failure.status());
    assertEquals("proxy_timeout", failure.errors().get(0).code());
  }

  @Test
  void toFailureShouldReturnGatewayTimeoutWhenConnectTimesOut() {
    var failure = ProxyHttpClient.toFailure(
        context(URL),
        new ConnectTimeoutException(CONNECT_TIMEOUT_MESSAGE),
        TIMEOUT
    );

    assertEquals("504", failure.status());
    assertEquals("proxy_timeout", failure.errors().get(0).code());
    assertEquals("Couldn't connect to " + HOST + " in time", failure.title());
  }

  @Test
  void toFailureShouldReturnGatewayTimeoutWhenTheDnsLookupTimesOut() {
    // how Netty reports it: the resolver's timeout under an UnknownHostException
    var dnsTimeout = new UnknownHostException("Failed to resolve '" + HOST + "'");
    dnsTimeout.initCause(new DnsNameResolverTimeoutException(
        new InetSocketAddress("127.0.0.1", 53),
        new DefaultDnsQuestion(HOST, DnsRecordType.A),
        "query via UDP timed out after 5000 milliseconds"
    ));

    var failure = ProxyHttpClient.toFailure(
        context(URL), new CompletionException(dnsTimeout), TIMEOUT
    );

    assertEquals("504", failure.status());
    assertEquals("proxy_timeout", failure.errors().get(0).code());
    assertEquals("Couldn't connect to " + HOST + " in time", failure.title());
  }

  @Test
  void toFailureShouldReturnGatewayTimeoutForASocketTimeout() {
    var failure = ProxyHttpClient.toFailure(
        context(URL), new SocketTimeoutException("Read timed out"), TIMEOUT
    );

    assertEquals("504", failure.status());
    assertEquals("proxy_timeout", failure.errors().get(0).code());
    assertEquals(HOST + " didn't respond within 20s", failure.title());
  }

  @Test
  void toFailureShouldReturnServerErrorForOtherFailures() {
    var failure = ProxyHttpClient.toFailure(
        context(URL), new IOException("Connection reset by peer"), TIMEOUT
    );

    assertEquals("500", failure.status());
    assertEquals("proxy_error", failure.errors().get(0).code());
  }

  @Test
  void toFailureShouldNameTheUrlWhenItHasNoParsableHost() {
    var url = "http://localhost:8082/a b";

    var failure = ProxyHttpClient.toFailure(
        context(url),
        new ConnectTimeoutException(CONNECT_TIMEOUT_MESSAGE),
        TIMEOUT
    );

    assertEquals("504", failure.status());
    assertEquals("Couldn't connect to " + url + " in time", failure.title());
  }

  @Test
  void toFailureShouldLeaveTheQueryStringOutOfAnUnparsableUrl() {
    var url = "http://localhost:8082/a b";

    Failure failure;
    List<LogRecord> logged;
    try (var logs = LogCapture.of(ProxyHttpClient.class)) {
      failure = ProxyHttpClient.toFailure(
          context(url + "?email=someone"),
          new ConnectTimeoutException(CONNECT_TIMEOUT_MESSAGE),
          TIMEOUT
      );
      logged = logs.records();
    }

    assertEquals("Couldn't connect to " + url + " in time", failure.title());
    // neither the log line nor the exception it carries names the query
    assertFalse(logged.isEmpty());
    for (var record : logged) {
      assertFalse(LogCapture.message(record).contains("email="), LogCapture.message(record));
      for (var cause = record.getThrown(); cause != null; cause = cause.getCause()) {
        assertFalse(String.valueOf(cause.getMessage()).contains("email="), cause.getMessage());
      }
    }
  }

  @Test
  void aRejectedCCloudRequestShouldForgetTheConnectionsHealthyCheck() throws Exception {
    var server = vertx.createHttpServer()
        .requestHandler(request -> request.response().setStatusCode(401).end())
        .listen(0)
        .toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
    try {
      var connectionState = Mockito.mock(CCloudConnectionState.class);
      var context = context("http://localhost:%d/kafka/v3/x".formatted(server.actualPort()));
      context.setProxyRequestMethod(HttpMethod.GET);
      context.setProxyRequestHeaders(MultiMap.caseInsensitiveMultiMap());
      context.setConnectionState(connectionState);

      new ProxyHttpClient<>(webClientFactory, vertx).send(context, TIMEOUT)
          .toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);

      assertEquals(401, context.getProxyResponseStatusCode());
      Mockito.verify(connectionState).forgetHealthyCheck();
    } finally {
      server.close();
    }
  }

  @Test
  void sendShouldLogAFailedRequestWithoutItsQueryString() throws Exception {
    // a port nothing listens on, so the request fails at once
    int port;
    try (var socket = new ServerSocket(0)) {
      port = socket.getLocalPort();
    }
    var context = context("http://localhost:%d/kafka/v3/x?email=someone".formatted(port));
    context.setProxyRequestMethod(HttpMethod.GET);
    context.setProxyRequestHeaders(MultiMap.caseInsensitiveMultiMap());

    List<String> errors;
    try (var logs = LogCapture.of(ProxyHttpClient.class)) {
      new ProxyHttpClient<>(webClientFactory, vertx).send(context, TIMEOUT)
          .toCompletionStage().toCompletableFuture()
          // the request is meant to fail; only what it logs matters here
          .handle((ok, e) -> e)
          .get(10, TimeUnit.SECONDS);
      errors = logs.messagesAtLeast(Level.SEVERE);
    }

    var request = "localhost:%d/kafka/v3/x".formatted(port);
    assertTrue(
        errors.stream().anyMatch(m -> m.contains(request)),
        () -> "no ERROR naming the request: " + errors
    );
    assertFalse(
        errors.stream().anyMatch(m -> m.contains("email=")),
        () -> "an ERROR logged the query string: " + errors
    );
  }

  @Test
  void aFailureShouldLeaveAQuotedQueryOutOfTheLogAndTheResponse() {
    // Vert.x's message for a malformed redirect quotes it whole
    var malformed = new IllegalArgumentException(
        "Illegal character in query at index 15: /next?token=abc def"
    );
    var context = context(URL);
    context.setProxyRequestMethod(HttpMethod.GET);

    Failure failure;
    List<LogRecord> logged;
    try (var logs = LogCapture.of(ProxyHttpClient.class)) {
      ProxyHttpClient.logFailure(context, malformed);
      failure = ProxyHttpClient.toFailure(context, malformed, TIMEOUT);
      logged = logs.records();
    }
    // as the log handlers do
    logged.forEach(new RedactUrlsLogFilter()::isLoggable);

    assertFalse(logged.isEmpty());
    for (var record : logged) {
      assertFalse(LogCapture.message(record).contains("token="), LogCapture.message(record));
      for (var cause = record.getThrown(); cause != null; cause = cause.getCause()) {
        assertFalse(cause.toString().contains("token="), cause.toString());
      }
    }
    var detail = failure.errors().get(0).detail();
    assertFalse(detail.contains("token="), detail);
  }

  private static ProxyContext context(String url) {
    var context = new ProxyContext(url, null, null, null, null, null);
    context.setProxyRequestAbsoluteUrl(url);
    return context;
  }
}
