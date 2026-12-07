package io.confluent.idesidecar.restapi.proxy;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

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
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.jboss.logmanager.ExtLogRecord;
import org.junit.jupiter.api.Test;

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
  void sendShouldLogAFailedRequestWithoutItsQueryString() throws Exception {
    // a port nothing listens on, so the request fails at once
    int port;
    try (var socket = new ServerSocket(0)) {
      port = socket.getLocalPort();
    }
    var context = context("http://localhost:%d/kafka/v3/x?email=someone".formatted(port));
    context.setProxyRequestMethod(HttpMethod.GET);
    context.setProxyRequestHeaders(MultiMap.caseInsensitiveMultiMap());
    var errors = captureErrors();

    try {
      new ProxyHttpClient<>(webClientFactory, vertx).send(context, TIMEOUT)
          .toCompletionStage().toCompletableFuture()
          .handle((ok, e) -> e)
          .get(10, TimeUnit.SECONDS);
    } finally {
      Logger.getLogger(ProxyHttpClient.class.getName()).removeHandler(errors.handler());
    }

    var request = "localhost:%d/kafka/v3/x".formatted(port);
    assertTrue(
        errors.messages().stream().anyMatch(m -> m.contains(request)),
        () -> "no ERROR naming the request: " + errors.messages()
    );
    assertFalse(
        errors.messages().stream().anyMatch(m -> m.contains("email=")),
        () -> "an ERROR logged the query string: " + errors.messages()
    );
  }

  private record Captured(java.util.logging.Handler handler, List<String> messages) {

  }

  private static Captured captureErrors() {
    var messages = new CopyOnWriteArrayList<String>();
    var handler = new java.util.logging.Handler() {
      @Override
      public void publish(LogRecord record) {
        if (record.getLevel().intValue() >= Level.SEVERE.intValue()) {
          messages.add(
              record instanceof ExtLogRecord ext ? ext.getFormattedMessage() : record.getMessage()
          );
        }
      }

      @Override
      public void flush() {
      }

      @Override
      public void close() {
      }
    };
    Logger.getLogger(ProxyHttpClient.class.getName()).addHandler(handler);
    return new Captured(handler, messages);
  }

  private static ProxyContext context(String url) {
    var context = new ProxyContext(url, null, null, null, null, null);
    context.setProxyRequestAbsoluteUrl(url);
    return context;
  }
}
