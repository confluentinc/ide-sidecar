package io.confluent.idesidecar.restapi.proxy;

import io.confluent.idesidecar.restapi.connections.CCloudConnectionState;
import io.confluent.idesidecar.restapi.exceptions.Failure;
import io.confluent.idesidecar.restapi.exceptions.ProcessorFailedException;
import io.confluent.idesidecar.restapi.util.ExceptionUtil;
import io.confluent.idesidecar.restapi.util.TimeUtil;
import io.confluent.idesidecar.restapi.util.UriUtil;
import io.confluent.idesidecar.restapi.util.WebClientFactory;
import io.quarkus.logging.Log;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import jakarta.ws.rs.core.Response;
import java.net.URI;
import java.net.URISyntaxException;
import java.time.Duration;

/**
 * HTTP client used when proxying requests to the Kafka REST and Schema Registry APIs.
 */
public class ProxyHttpClient<T extends ProxyContext> {

  WebClientFactory webClientFactory;
  Vertx vertx;

  public ProxyHttpClient(WebClientFactory webClientFactory, Vertx vertx) {
    this.webClientFactory = webClientFactory;
    this.vertx = vertx;
  }

  /**
   * Send the proxied request with the default request timeout.
   */
  public Future<T> send(T context) {
    return send(context, WebClientFactory.WEBCLIENT_REQUEST_TIMEOUT_SECONDS);
  }

  /**
   * Send the proxied request, failing with 504 if it doesn't finish within {@code timeout}.
   */
  public Future<T> send(T context, Duration timeout) {
    var webClient = context.getWebClientOptions() != null
        ? WebClientFactory.createWebClient(vertx, context.getWebClientOptions())
        : webClientFactory.getWebClient();
    return webClient
        .requestAbs(context.getProxyRequestMethod(), context.getProxyRequestAbsoluteUrl())
        .timeout(timeout.toMillis())
        .putHeaders(context.getProxyRequestHeaders())
        .sendBuffer(context.getProxyRequestBody())
        .compose(
            // If success, update context and pass it to the next processor
            // Success means we were able to make a call to the server & we got a response.
            proxyResponse -> {
              context.setProxyResponseHeaders(proxyResponse.headers());
              context.setProxyResponseStatusCode(proxyResponse.statusCode());
              if (proxyResponse.statusCode() == 401
                  && context.getConnectionState() instanceof CCloudConnectionState ccloud) {
                // the session may have been revoked, so its next status refresh checks again
                ccloud.forgetHealthyCheck();
              }
              context.setProxyResponseBody(proxyResponse.body());
              return Future.succeededFuture(context);
            },
            // If failure, stop the chain and return a failed future.
            // This covers cases where the request was not sent to the server, we failed to
            // get a response, or the exchange didn't finish within the timeout.
            throwable -> {
              logFailure(context, throwable);
              return Future.failedFuture(
                  new ProcessorFailedException(toFailure(context, throwable, timeout))
              );
            }
        );
  }

  static void logFailure(ProxyContext context, Throwable throwable) {
    Log.errorf(
        throwable,
        "Proxied %s %s failed",
        context.getProxyRequestMethod(),
        UriUtil.withoutQuery(context.getProxyRequestAbsoluteUrl())
    );
  }

  /**
   * Map a failed send to the response the caller sees: 504 when the server stalled or couldn't be
   * reached in time, and 500 otherwise.
   */
  static Failure toFailure(ProxyContext context, Throwable throwable, Duration timeout) {
    var timedOut = ExceptionUtil.findTimeout(throwable);
    if (timedOut == null) {
      return context
          .error("proxy_error", UriUtil.redactUrls(throwable.getMessage()))
          .failf(
              Response.Status.INTERNAL_SERVER_ERROR.getStatusCode(),
              "Something went wrong while proxying request"
          );
    }
    var host = hostOf(context.getProxyRequestAbsoluteUrl());
    return context
        .error("proxy_timeout", UriUtil.redactUrls(timedOut.getMessage()))
        .fail(
            Response.Status.GATEWAY_TIMEOUT.getStatusCode(),
            ExceptionUtil.isConnectTimeout(throwable)
                ? "Couldn't connect to %s in time".formatted(host)
                : "%s didn't respond within %s".formatted(
                    host, TimeUtil.humanReadableDuration(timeout)
                )
        );
  }

  /**
   * The URL's host, or the URL without its query string when {@link URI} can't parse it (Vert.x's
   * parser is more lenient).
   */
  private static String hostOf(String url) {
    try {
      var host = URI.create(url).getHost();
      return host != null ? host : UriUtil.withoutQuery(url);
    } catch (IllegalArgumentException e) {
      // not the exception itself: its message quotes the whole URL, query string included
      var reason = e.getCause() instanceof URISyntaxException syntax
          ? "%s at index %d".formatted(syntax.getReason(), syntax.getIndex())
          : "not a URI";
      Log.errorf("Couldn't read the host of proxied URL %s: %s", UriUtil.withoutQuery(url), reason);
      return UriUtil.withoutQuery(url);
    }
  }
}
